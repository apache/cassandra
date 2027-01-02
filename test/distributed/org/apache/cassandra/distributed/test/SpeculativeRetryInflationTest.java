/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import com.codahale.metrics.Timer;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.concurrent.ScheduledThreadPoolExecutorPlus;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommandVerbHandler;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.metrics.CassandraMetricsRegistry;
import org.apache.cassandra.service.CassandraDaemon;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * CASSANDRA-20743: the 99p speculative retry threshold is computed from CoordinatorReadLatency, and that
 * metric includes the latency of reads that already speculated (threshold + latency of the extra replica).
 * When more than 1% of reads hit a slow replica, the p99 lands among those speculated reads, so each
 * recomputation returns roughly "previous threshold + a bit", and the threshold ratchets up until it reaches
 * the slow replica's latency, at which point speculation no longer helps.
 * <p>
 * The threshold must stay well below the slow replica's latency while a replica is occasionally slow.
 * <p>
 * Setup: RF=3, QUORUM reads coordinated by node1. After a healthy warm-up, replicas 2 and 3 delay SLOW_PERCENT%
 * of reads by SLOW_MS.
 * The periodic threshold updater is disabled on node1 and invoked manually once per round.
 */
public class SpeculativeRetryInflationTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(SpeculativeRetryInflationTest.class);

    private static final int SLOW_MS = 100;
    private static final int SLOW_PERCENT = 2;
    private static final int WARMUP_ROUNDS = 2;
    private static final int ROUNDS = 20;
    private static final int READS_PER_ROUND = 500;

    @Test
    public void thresholdDoesNotInflateWithSlowReplica() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withInstanceInitializer(SlowReplica::install)
                                           .start()))
        {
            cluster.get(1).runOnInstance(() -> ((ScheduledThreadPoolExecutorPlus) ScheduledExecutors.optionalTasks).remove(CassandraDaemon.SPECULATION_THRESHOLD_UPDATER));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.kv (k int PRIMARY KEY, v int) WITH speculative_retry = '99p'"));
            for (int k = 0; k < 100; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.kv (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);

            // Healthy cluster first, so the threshold starts at the real p99 of fast reads.
            List<Long> thresholds = new ArrayList<>();
            for (int round = 0; round < ROUNDS; round++)
            {
                if (round == WARMUP_ROUNDS)
                {
                    cluster.get(2).runOnInstance(() -> SlowReplica.enabled = true);
                    cluster.get(3).runOnInstance(() -> SlowReplica.enabled = true);
                    logger.info("Replicas 2 and 3 are now slow");
                }

                for (int i = 0; i < READS_PER_ROUND; i++)
                    cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.kv WHERE k = ?"), ConsistencyLevel.QUORUM, i % 100);

                long[] stats = cluster.get(1).callOnInstance(() -> {
                    ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("kv");
                    cfs.updateSpeculationThreshold();
                    return new long[]{ cfs.sampleReadLatencyMicros, cfs.metric.speculativeRetries.getCount() };
                });
                thresholds.add(stats[0]);
                logger.info("Round {}: threshold = {}us, speculative retries so far = {}", round, stats[0], stats[1]);
            }

            // Before the fix the threshold grows by one histogram bucket (x1.2) every few rounds, from ~0.6ms
            // to ~17-20ms over 20 rounds. With the fix it stays at a few ms at most, depending on in-JVM noise.
            long last = thresholds.get(thresholds.size() - 1);
            assertThat(last).as("threshold history: %s", thresholds).isLessThan(TimeUnit.MILLISECONDS.toMicros(SLOW_MS / 10));

            // The samples the threshold is computed from are exposed as a table metric
            boolean metricRecorded = cluster.get(1).callOnInstance(() -> {
                Map<String, Timer> timers = CassandraMetricsRegistry.Metrics.getTimers((name, metric) -> name.contains("ReplicaReadLatencyForSpeculation")
                                                                                                         && name.endsWith(KEYSPACE + ".kv"));
                return !timers.isEmpty() && timers.values().stream().allMatch(t -> t.getCount() > 0);
            });
            assertThat(metricRecorded).as("ReplicaReadLatencyForSpeculation is registered and has samples").isTrue();
        }
    }

    public static class SlowReplica
    {
        static volatile boolean enabled;

        static void install(ClassLoader cl, int node)
        {
            if (node == 1)
                return;
            new ByteBuddy().rebase(ReadCommandVerbHandler.class)
                           .method(named("doVerb"))
                           .intercept(MethodDelegation.to(SlowReplica.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void doVerb(@SuperCall Callable<Void> r) throws Exception
        {
            if (enabled && ThreadLocalRandom.current().nextInt(100) < SLOW_PERCENT)
                Thread.sleep(SLOW_MS);
            r.call();
        }
    }
}
