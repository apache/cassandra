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

import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.ContentionStrategy;
import org.apache.cassandra.service.paxos.PaxosState;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.PAXOS_USE_SELF_EXECUTION;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_REQ;
import static org.apache.cassandra.net.Verb.PAXOS2_PREPARE_RSP;
import static org.apache.cassandra.service.paxos.PaxosState.MaybePromise.Outcome.PROMISE;

public class CASContentionTest extends CASTestBase
{
    private static Cluster THREE_NODES;

    static
    {
        CassandraRelevantProperties.TCM_USE_ATOMIC_LONG_PROCESSOR.setBoolean(true);
    }

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        PAXOS_USE_SELF_EXECUTION.setBoolean(false);
        TestBaseImpl.beforeClass();
        Consumer<IInstanceConfig> conf = config -> config
                .set("paxos_variant", "v2")
                .set("write_request_timeout_in_ms", 20000L)
                .set("cas_contention_timeout_in_ms", 20000L)
                .set("request_timeout_in_ms", 20000L);
        THREE_NODES = init(Cluster.create(3, conf));
    }

    @AfterClass
    public static void afterClass()
    {
        if (THREE_NODES != null)
            THREE_NODES.close();
    }

    @Test
    public void testDynamicContentionTracing() throws Throwable
    {
        try
        {

            String tableName = tableName("tbl");
            THREE_NODES.schemaChange("CREATE TABLE " + KEYSPACE + '.' + tableName + " (pk int, v int, PRIMARY KEY (pk))");

            CountDownLatch haveStarted = new CountDownLatch(1);
            CountDownLatch haveInvalidated = new CountDownLatch(1);
            THREE_NODES.verbs(PAXOS2_PREPARE_REQ).from(1).messagesMatching((from, to, verb) -> {
                haveStarted.countDown();
                Uninterruptibles.awaitUninterruptibly(haveInvalidated);
                return false;
            }).drop();
            THREE_NODES.get(1).runOnInstance(() -> ContentionStrategy.setStrategy("trace=1"));
            Future<?> insert = THREE_NODES.get(1).async(() -> {
                THREE_NODES.coordinator(1).execute("INSERT INTO " + KEYSPACE + '.' + tableName + " (pk, v) VALUES (1, 1) IF NOT EXISTS", QUORUM);
            }).call();
            haveStarted.await();
            THREE_NODES.coordinator(2).execute("INSERT INTO " + KEYSPACE + '.' + tableName + " (pk, v) VALUES (1, 1) IF NOT EXISTS", QUORUM);
            haveInvalidated.countDown();
            THREE_NODES.filters().reset();
            insert.get();
            Uninterruptibles.sleepUninterruptibly(1L, TimeUnit.SECONDS);
            THREE_NODES.forEach(i -> i.runOnInstance(() -> FBUtilities.waitOnFuture(Stage.TRACING.submit(() -> {}))));
            Object[][] result = THREE_NODES.coordinator(1).execute("SELECT parameters FROM system_traces.sessions", QUORUM);
            Assert.assertEquals(1, result.length);
            Assert.assertEquals(1, result[0].length);
            Assert.assertTrue(Map.class.isAssignableFrom(result[0][0].getClass()));
            Map<?, ?> params = (Map<?, ?>) result[0][0];
            Assert.assertEquals("SERIAL", params.get("consistency"));
            Assert.assertEquals(tableName, params.get("table"));
            Assert.assertEquals(KEYSPACE, params.get("keyspace"));
            Assert.assertEquals("1", params.get("partitionKey"));
            Assert.assertEquals("write", params.get("kind"));
        }
        finally
        {
            THREE_NODES.filters().reset();
        }
    }

    @Test
    public void testRetryAfterDifferentReadPromises() throws Exception
    {
        checkRetry(1, 2, Reply.PERMIT_READ);
    }

    @Test
    public void testLowerRejectionAfterReadPermission() throws Exception
    {
        checkRetry(2, 1, Reply.REJECT);
    }

    @Test
    public void testLowerRefreshAfterReadPermission() throws Exception
    {
        checkRetry(2, 1, Reply.REFRESH);
    }

    private enum Reply { PERMIT_READ, REJECT, REFRESH }

    private void checkRetry(int firstHours, int secondHours, Reply secondReply) throws Exception
    {
        String table = tableName();
        String name = KEYSPACE + '.' + table;
        THREE_NODES.schemaChange("CREATE TABLE " + name + " (pk int PRIMARY KEY, v int)");
        boolean refresh = secondReply == Reply.REFRESH;
        if (refresh)
        {
            // Only nodes 1 and 2 see the first commit. Node 3 must be refreshed during prepare.
            try (AutoCloseable ignored = drop(THREE_NODES, 1, to(3), to(3), to(3)))
            {
                assertRows(THREE_NODES.coordinator(1).execute("INSERT INTO " + name + " (pk, v) VALUES (1, 1) IF NOT EXISTS", QUORUM), row(true));
            }
        }

        long now = FBUtilities.timestampMicros();
        for (int node = 2; node <= 3; node++)
        {
            long micros = now + TimeUnit.HOURS.toMicros(node == 2 ? firstHours : secondHours);
            boolean write = node == 3 && secondReply == Reply.REJECT;
            THREE_NODES.get(node).runOnInstance(() -> {
                Ballot future = Ballot.atUnixMicrosWithLsb(micros, 0, Ballot.Flag.GLOBAL);
                try (PaxosState state = PaxosState.get(Util.dk(1), Schema.instance.getTableMetadata(KEYSPACE, table)))
                {
                    Assert.assertEquals(PROMISE, state.promiseIfNewer(future, write).outcome());
                }
            });
        }

        try
        {
            // Force the same prepare quorum on each attempt. Deliver both replies synchronously
            // so node 1 processes node 2's reply first, regardless of arrival order.
            THREE_NODES.verbs(PAXOS2_PREPARE_REQ).from(1).to(1).drop();
            AtomicInteger rounds = new AtomicInteger();
            IMessage[] replies = new IMessage[2];
            THREE_NODES.verbs(PAXOS2_PREPARE_RSP).from(2, 3).to(1).outbound().messagesMatching((from, to, message) -> {
                synchronized (replies)
                {
                    replies[from - 2] = message;
                    if (replies[0] != null && replies[1] != null)
                    {
                        rounds.incrementAndGet();
                        THREE_NODES.get(1).sync(() -> {
                            THREE_NODES.get(1).receiveMessageWithInvokingThread(replies[0]);
                            THREE_NODES.get(1).receiveMessageWithInvokingThread(replies[1]);
                        }).run();
                        replies[0] = replies[1] = null;
                    }
                }
                return true;
            }).drop();

            String query = refresh ? "UPDATE " + name + " SET v = 2 WHERE pk = 1 IF v = 1"
                                   : "INSERT INTO " + name + " (pk, v) VALUES (1, 2) IF NOT EXISTS";
            assertRows(THREE_NODES.coordinator(1).execute(query, QUORUM), row(true));
            assertRows(THREE_NODES.coordinator(1).execute("SELECT v FROM " + name + " WHERE pk = 1", QUORUM), row(2));
            Assert.assertEquals("CAS should retry once above both promises", 2, rounds.get());
        }
        finally
        {
            THREE_NODES.filters().reset();
        }
    }
}
