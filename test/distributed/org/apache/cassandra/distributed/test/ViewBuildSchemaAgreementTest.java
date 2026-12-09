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

import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.MigrationCoordinator;

import static java.util.concurrent.TimeUnit.MINUTES;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.config.CassandraRelevantProperties.MIGRATION_DELAY;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitGossipSchemaMatch;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class ViewBuildSchemaAgreementTest extends TestBaseImpl
{
    private static final int ROWS = 100;

    /**
     * A node starts to build a new view before it gossips the schema version with the view, so every node may still
     * gossip the version without it. The build must not take that for schema agreement and send view mutations to
     * a replica that has no view table yet (CASSANDRA-15845).
     */
    @Test
    public void testBuildWaitsForReplicasToLearnTheView() throws Throwable
    {
        // node 2 pulls a schema version it sees in gossip at once, however long the nodes have been up
        try (WithProperties properties = new WithProperties().set(MIGRATION_DELAY, Integer.MAX_VALUE);
             Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("materialized_views_enabled", true))
                                           .withInstanceInitializer(DelayedSchemaAnnouncement::install)
                                           .start(), 1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            for (int k = 0; k < ROWS; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ALL, k, ROWS + k);

            // node 2 learns of the view only once node 1 gossips its new schema version, which node 1 does late
            cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id).from(1).to(2).drop();
            cluster.get(1).runOnInstance(() -> DelayedSchemaAnnouncement.delayNext.set(true));
            cluster.coordinator(1).execute("CREATE MATERIALIZED VIEW " + KEYSPACE + ".t_by_v AS SELECT * FROM " + KEYSPACE + ".t " +
                                           "WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", ALL);

            awaitGossipSchemaMatch(cluster);
            await().atMost(1, MINUTES)
                   .untilAsserted(() -> assertThat(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t_by_v"), ALL)).hasNumberOfRows(ROWS));
            assertThat(cluster.get(2).logs().grep("incompatible schema encountered while deserializing|Attempting to mutate non-existant table").getResult()).isEmpty();
        }
    }

    public static class DelayedSchemaAnnouncement
    {
        static final AtomicBoolean delayNext = new AtomicBoolean();

        static void install(ClassLoader cl, int node)
        {
            if (node != 1)
                return;

            new ByteBuddy().rebase(MigrationCoordinator.class)
                           .method(named("announce"))
                           .intercept(MethodDelegation.to(DelayedSchemaAnnouncement.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void announce(UUID schemaVersion, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (delayNext.getAndSet(false))
                Uninterruptibles.sleepUninterruptibly(2, TimeUnit.SECONDS);
            zuper.call();
        }
    }
}
