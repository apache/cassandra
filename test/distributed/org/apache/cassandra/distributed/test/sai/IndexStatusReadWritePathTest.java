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

package org.apache.cassandra.distributed.test.sai;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.schema.SystemDistributedKeyspace.NodeIndexStatuses;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.lang.String.format;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.sai.SAIUtil.waitForIndexQueryable;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class IndexStatusReadWritePathTest extends IndexStatusTestBase
{
    private static final String TABLE = "t";
    private static final String CREATE_KEYSPACE = "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}";
    private static final String CREATE_TABLE = "CREATE TABLE %s.t (pk int PRIMARY KEY, a int, b int, c int)";
    private static final String CREATE_INDEX = "CREATE INDEX %s ON %s.t(%s) USING 'sai'";

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        cluster = init(Cluster.build(3)
                              .withConfig(config -> config.with(GOSSIP).with(NETWORK).set("index_status_poll_interval", "1s"))
                              .withInstanceInitializer(IndexStatusReadWritePathTest::installProbes)
                              .start());
    }

    @AfterClass
    public static void teardownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetProbes()
    {
        cluster.filters().reset();
        for (IInvokableInstance instance : cluster)
            instance.runOnInstance(() -> {
                WriteProbe.RECORDS.clear();
                QueryPathReadProbe.RECORDS.clear();
            });
    }

    // Index drops are applied by the schema listener on the GlobalLogFollower thread. Their status writes must run on
    // the propagation executor, outside the IndexStatusManager monitor, so that a slow or failing QUORUM write blocks
    // neither index reads nor the application of later metadata epochs.
    @Test
    public void indexDropDoesNotWriteUnderMonitorOrOnLogThread() throws Exception
    {
        String ks = "drop_threading_ks";
        createKeyspaceWithIndexes(ks, "drop_a", "a", "drop_b", "b", "drop_c", "c");
        cluster.coordinator(1).execute(format("INSERT INTO %s.t (pk, a, b, c) VALUES (0, 0, 0, 0)", ks), ConsistencyLevel.ALL);

        cluster.schemaChange(format("DROP INDEX %s.drop_a", ks));
        // Status writes may run asynchronously, so wait for the drop's write before checking where it ran.
        await().atMost(30, TimeUnit.SECONDS).until(() -> records(cluster.get(1)).stream().anyMatch(r -> r.startsWith("setIndexRemoved")));
        List<String> writes = records(cluster.get(1)).stream()
                                                     .filter(r -> r.startsWith("setIndexRemoved") || r.startsWith("updateIndexStatus"))
                                                     .collect(Collectors.toList());
        assertFalse("Expected the drop to write status rows on node1", writes.isEmpty());

        // With node1's mutations dropped, a status write under the monitor would hold it for write_request_timeout.
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(1).drop();
        ExecutorService executor = Executors.newSingleThreadExecutor();
        long queryMillis;
        try
        {
            Future<?> drop = executor.submit(() -> cluster.schemaChange(format("DROP INDEX %s.drop_b", ks)));
            Thread.sleep(500);
            long start = System.nanoTime();
            cluster.coordinator(1).execute(format("SELECT pk FROM %s.t WHERE c = 0", ks), ConsistencyLevel.ONE);
            queryMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            cluster.filters().reset();
            drop.get(60, TimeUnit.SECONDS);
        }
        finally
        {
            executor.shutdownNow();
        }

        List<String> underLock = writes.stream().filter(r -> r.contains("lock=true")).collect(Collectors.toList());
        List<String> onLogThread = writes.stream().filter(r -> r.contains("log=true")).collect(Collectors.toList());
        assertTrue("Status writes for DROP INDEX ran while holding the IndexStatusManager monitor: " + underLock, underLock.isEmpty());
        assertTrue("Status writes for DROP INDEX ran on the metadata log thread: " + onLogThread, onLogThread.isEmpty());
        assertTrue("An SAI query on another index took " + queryMillis + "ms while a DROP INDEX was propagating", queryMillis < 1000);
    }

    // Removing a status row is a distributed write, so a local flush of index_build_status adds nothing to its
    // durability or visibility, and the local node may not even replicate that node_id partition.
    @Test
    public void dropIndexDoesNotFlushStatusTable()
    {
        String ks = "drop_flush_ks";
        createKeyspaceWithIndexes(ks, "flush_a", "a");

        cluster.schemaChange(format("DROP INDEX %s.flush_a", ks));
        await().atMost(30, TimeUnit.SECONDS).until(() -> records(cluster.get(1)).stream().anyMatch(r -> r.startsWith("setIndexRemoved")));

        List<String> flushes = records(cluster.get(1)).stream()
                                                      .filter(r -> r.startsWith("forceBlockingFlush|" + SystemDistributedKeyspace.INDEX_BUILD_STATUS))
                                                      .collect(Collectors.toList());
        assertTrue("DROP INDEX ran " + flushes.size() + " blocking flushes of index_build_status: " + flushes, flushes.isEmpty());
    }

    // An UNKNOWN peer status must not make the SAI query path read system_distributed. Coordinators reach status
    // lookups through ReplicaPlans.candidatesForRead -> filterForQuery for each replica plan a range read builds, so a
    // lookup that polled would repeat the reads on every query until the status had a row in the table.
    @Test
    public void indexQueryDoesNotIssueDistributedReads()
    {
        // Background polls run on the propagation executor, so the probe only records reads made from the query path.
        String ks = "query_path_ks";
        String index = "query_path_idx";
        createKeyspaceWithIndexes(ks, index, "a");
        cluster.coordinator(1).execute(format("INSERT INTO %s.t (pk, a, b, c) VALUES (0, 0, 0, 0)", ks), ConsistencyLevel.ALL);

        // Simulate a peer status that has no row in index_build_status, e.g. from a peer whose write failed or that has not switched to the table yet.
        int node2 = cluster.get(2).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
        cluster.get(1).runOnInstance(() -> {
            QueryProcessor.execute(format("DELETE FROM %s.%s WHERE node_id = ? AND keyspace_name = ? AND index_name = ?",
                                          SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                   org.apache.cassandra.db.ConsistencyLevel.ALL, node2, ks, index);
            IndexStatusManager.instance.peerIndexStatus.computeIfPresent(new NodeId(node2), (id, statuses) -> {
                Map<String, Index.Status> remaining = new HashMap<>(statuses);
                remaining.remove(ks + '.' + index);
                return Collections.unmodifiableMap(remaining);
            });
            QueryPathReadProbe.RECORDS.clear();
        });

        for (int i = 0; i < 5; i++)
            cluster.coordinator(1).execute(format("SELECT pk FROM %s.t WHERE a = 0", ks), ConsistencyLevel.ONE);

        List<String> reads = cluster.get(1).callOnInstance(() -> new ArrayList<>(QueryPathReadProbe.RECORDS));
        assertTrue("5 SAI queries issued " + reads.size() + " distributed reads of system_distributed from the query path: " + reads,
                   reads.isEmpty());
    }

    // A status change made while gossip is disabled must still reach peers, which read it from the table.
    @Test
    public void indexStatusChangedWhileGossipDisabledReachesPeers()
    {
        String ks = "gossip_reenable_ks";
        String index = "gossip_reenable_idx";
        createKeyspaceWithIndexes(ks, index, "a");

        cluster.get(2).nodetoolResult("disablegossip").asserts().success();
        try
        {
            markIndexFailed(cluster.get(2), ks, TABLE, index);
        }
        finally
        {
            cluster.get(2).nodetoolResult("enablegossip").asserts().success();
        }

        for (int observer = 1; observer <= cluster.size(); observer++)
            awaitStatus(cluster, observer, 2, ks, index, Index.Status.BUILD_FAILED);
        for (int observer = 1; observer <= cluster.size(); observer++)
        {
            for (int replica : new int[]{ 1, 3 })
                assertEquals(format("node %d's view of node %d", observer, replica), Index.Status.BUILD_SUCCEEDED, statusOf(cluster, observer, replica, ks, index));
        }
    }

    @Test
    public void indexExceptionsWithTwoIndexes()
    {
        String ks = "index_exceptions_ks";
        String indexA = "exceptions_a";
        String indexB = "exceptions_b";
        String query = format("SELECT pk FROM %s.t WHERE a = 0 AND b = 0", ks);

        // The failure counts below assume RF 2 at LOCAL_QUORUM.
        cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}", ks));
        cluster.schemaChange(format(CREATE_TABLE, ks));
        executeOnAllCoordinators(query + " ALLOW FILTERING");
        executeOnAllCoordinators(format("SELECT pk FROM %s.t WHERE b = 0 ALLOW FILTERING", ks));
        executeOnAllCoordinators(format("SELECT pk FROM %s.t WHERE a = 0 ALLOW FILTERING", ks));

        cluster.schemaChange(format(CREATE_INDEX, indexA, ks, "a"));
        cluster.schemaChange(format(CREATE_INDEX, indexB, ks, "b"));
        for (int observer = 1; observer <= cluster.size(); observer++)
            for (int replica = 1; replica <= cluster.size(); replica++)
                awaitStatus(cluster, observer, replica, ks, indexA, Index.Status.BUILD_SUCCEEDED);

        // Mark only indexB as building on node3, leaving indexA in BUILD_SUCCEEDED
        markIndexBuilding(cluster.get(3), ks, TABLE, indexB);
        for (int observer = 1; observer <= cluster.size(); observer++)
            awaitStatus(cluster, observer, 3, ks, indexB, Index.Status.FULL_REBUILD_STARTED);
        assertThatThrownBy(() -> executeOnAllCoordinators(query))
                .hasMessageContaining("Operation failed - received 1 responses and 1 failures: INDEX_BUILD_IN_PROGRESS");

        // Mark indexB as building on node2 as well
        markIndexBuilding(cluster.get(2), ks, TABLE, indexB);
        for (int observer = 1; observer <= cluster.size(); observer++)
            awaitStatus(cluster, observer, 2, ks, indexB, Index.Status.FULL_REBUILD_STARTED);
        assertThatThrownBy(() -> executeOnAllCoordinators(query))
                .hasMessageContaining("Operation failed - received 1 responses and 1 failures: INDEX_BUILD_IN_PROGRESS");

        // Mark indexB as failed on node1
        markIndexFailed(cluster.get(1), ks, TABLE, indexB);
        for (int observer = 1; observer <= cluster.size(); observer++)
            awaitStatus(cluster, observer, 1, ks, indexB, Index.Status.BUILD_FAILED);
        assertThatThrownBy(() -> executeOnAllCoordinators(query))
                .hasMessageMatching("^Operation failed - received 0 responses and 2 failures: INDEX_NOT_AVAILABLE from .+, INDEX_BUILD_IN_PROGRESS from .+$");
    }

    private static void executeOnAllCoordinators(String query)
    {
        for (int node = 1; node <= cluster.size(); node++)
            assertEquals(0, cluster.coordinator(node).execute(query, ConsistencyLevel.LOCAL_QUORUM).length);
    }

    private static void createKeyspaceWithIndexes(String ks, String... indexesAndColumns)
    {
        cluster.schemaChange(format(CREATE_KEYSPACE, ks));
        cluster.schemaChange(format(CREATE_TABLE, ks));
        for (int i = 0; i < indexesAndColumns.length; i += 2)
            cluster.schemaChange(format(CREATE_INDEX, indexesAndColumns[i], ks, indexesAndColumns[i + 1]));
        waitForIndexQueryable(cluster, ks);
        for (IInvokableInstance instance : cluster)
            instance.runOnInstance(() -> WriteProbe.RECORDS.clear());
    }

    private static List<String> records(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> new ArrayList<>(WriteProbe.RECORDS));
    }

    // A class can be rebased only once per instance, so both probes are installed together.
    @SuppressWarnings({ "unused", "resource" })
    static void installProbes(ClassLoader loader, int node)
    {
        new ByteBuddy().rebase(SystemDistributedKeyspace.class)
                       .method(named("setIndexRemoved")).intercept(MethodDelegation.to(WriteProbe.SetIndexRemoved.class))
                       .method(named("updateIndexStatus")).intercept(MethodDelegation.to(WriteProbe.UpdateIndexStatus.class))
                       .method(named("forceBlockingFlush")).intercept(MethodDelegation.to(WriteProbe.ForceBlockingFlush.class))
                       .method(named("readAllIndexStatuses")).intercept(MethodDelegation.to(QueryPathReadProbe.ReadAllIndexStatuses.class))
                       .method(named("readIndexStatusVersions")).intercept(MethodDelegation.to(QueryPathReadProbe.ReadIndexStatusVersions.class))
                       .method(named("readNodeIndexStatuses")).intercept(MethodDelegation.to(QueryPathReadProbe.ReadNodeIndexStatuses.class))
                       .make()
                       .load(loader, ClassLoadingStrategy.Default.INJECTION);
    }

    public static class WriteProbe
    {
        public static final ConcurrentLinkedQueue<String> RECORDS = new ConcurrentLinkedQueue<>();

        static void record(String method, String detail)
        {
            boolean onLogThread = false;
            for (StackTraceElement frame : Thread.currentThread().getStackTrace())
            {
                String className = frame.getClassName();
                if (className.startsWith("org.apache.cassandra.tcm.listeners.SchemaListener") || className.startsWith("org.apache.cassandra.tcm.log.LocalLog"))
                {
                    onLogThread = true;
                    break;
                }
            }
            RECORDS.add(String.join("|", method, detail,
                                    "lock=" + Thread.holdsLock(IndexStatusManager.instance),
                                    "log=" + onLogThread,
                                    "thread=" + Thread.currentThread().getName()));
        }

        public static class SetIndexRemoved
        {
            @SuppressWarnings("unused")
            public static void setIndexRemoved(NodeId nodeId, String keyspace, String index, @SuperCall Callable<?> zuper) throws Exception
            {
                record("setIndexRemoved", keyspace + '.' + index);
                zuper.call();
            }
        }

        public static class UpdateIndexStatus
        {
            @SuppressWarnings("unused")
            public static void updateIndexStatus(NodeId nodeId, String keyspace, String index, Index.Status status, @SuperCall Callable<?> zuper) throws Exception
            {
                record("updateIndexStatus", keyspace + '.' + index + '=' + status);
                zuper.call();
            }
        }

        public static class ForceBlockingFlush
        {
            @SuppressWarnings("unused")
            public static void forceBlockingFlush(String table, ColumnFamilyStore.FlushReason reason, @SuperCall Callable<?> zuper) throws Exception
            {
                record("forceBlockingFlush", table);
                zuper.call();
            }
        }
    }

    public static class QueryPathReadProbe
    {
        public static final ConcurrentLinkedQueue<String> RECORDS = new ConcurrentLinkedQueue<>();

        static void recordIfOnQueryPath(String method)
        {
            for (StackTraceElement frame : Thread.currentThread().getStackTrace())
            {
                if (frame.getClassName().equals("org.apache.cassandra.locator.ReplicaPlans") || frame.getMethodName().equals("checkQueryability"))
                {
                    RECORDS.add(method + "|lock=" + Thread.holdsLock(IndexStatusManager.instance) + "|thread=" + Thread.currentThread().getName());
                    return;
                }
            }
        }

        public static class ReadAllIndexStatuses
        {
            @SuppressWarnings("unused")
            public static Map<NodeId, NodeIndexStatuses> readAllIndexStatuses(@SuperCall Callable<Map<NodeId, NodeIndexStatuses>> zuper) throws Exception
            {
                recordIfOnQueryPath("readAllIndexStatuses");
                return zuper.call();
            }
        }

        public static class ReadIndexStatusVersions
        {
            @SuppressWarnings("unused")
            public static Map<NodeId, UUID> readIndexStatusVersions(@SuperCall Callable<Map<NodeId, UUID>> zuper) throws Exception
            {
                recordIfOnQueryPath("readIndexStatusVersions");
                return zuper.call();
            }
        }

        public static class ReadNodeIndexStatuses
        {
            @SuppressWarnings("unused")
            public static NodeIndexStatuses readNodeIndexStatuses(NodeId nodeId, @SuperCall Callable<NodeIndexStatuses> zuper) throws Exception
            {
                recordIfOnQueryPath("readNodeIndexStatuses");
                return zuper.call();
            }
        }
    }
}
