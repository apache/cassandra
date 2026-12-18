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

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static java.lang.String.format;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class IndexStatusStaleReplicaTest extends IndexStatusTestBase
{
    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws Exception
    {
        cluster = init(Cluster.build(4)
                              .withConfig(c -> c.with(GOSSIP, NETWORK).set("hinted_handoff_enabled", false).set("index_status_poll_interval", "1h"))
                              .start());
    }

    @AfterClass
    public static void teardownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    // Each test leaves nodes down and replicas stale. Bring every node back, then read the status table at ALL so read
    // repair brings every replica up to date before the next test.
    @After
    public void restoreCluster() throws Exception
    {
        cluster.filters().reset();
        for (int node = 1; node <= cluster.size(); node++)
        {
            if (cluster.get(node).isShutdown())
                cluster.get(node).startup();
        }
        for (int observer = 1; observer <= cluster.size(); observer++)
        {
            for (int node = 1; node <= cluster.size(); node++)
            {
                if (node != observer)
                    awaitAlive(observer, node, true);
            }
        }
        cluster.coordinator(1).execute(format("SELECT * FROM %s.%s", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS), ConsistencyLevel.ALL);
    }

    // A reader whose QUORUM poll fails falls back to ONE. If the only live replica of a writer's partition missed the
    // writer's latest status, the reader must not go back to the older status that replica holds.
    @Test
    public void staleReplicaReadAtOneDoesNotRevertPeerStatus() throws Exception
    {
        String table = "stale_t";
        String index = "stale_idx";
        Roles roles = createIndexAndPickRoles(table, index);

        // The stale replica misses the writer's failure. Hints are off, so it never receives it.
        cluster.get(roles.stale).shutdown().get();
        awaitAlive(roles.reader, roles.stale, false);
        awaitAlive(roles.writer, roles.stale, false);
        markWriterFailedAndPoll(roles, table, index);

        // The stale replica's own first poll would read at QUORUM and repair itself. Dropping its read requests
        // makes those reads fall back to ONE, which it serves locally.
        cluster.filters().verbs(Verb.READ_REQ.id, Verb.RANGE_REQ.id).from(roles.stale).drop();
        cluster.get(roles.stale).startup();
        awaitAlive(roles.reader, roles.stale, true);
        isolateStaleReplica(roles);

        poll(cluster.get(roles.reader));
        assertEquals("The reader went back to the stale replica's older status", Index.Status.BUILD_FAILED, statusOf(cluster, roles.reader, roles.writer, KEYSPACE, index));
    }

    // If the only live replica of a writer's partition has no copy of it at all, a reader's version scan at ONE leaves
    // the writer out. The reader must keep the writer's last status rather than drop it, which would read as UNKNOWN.
    @Test
    public void replicaMissingPartitionAtOneDoesNotDropPeerStatus() throws Exception
    {
        String table = "missing_t";
        String index = "missing_idx";
        Roles roles = createIndexAndPickRoles(table, index);
        markWriterFailedAndPoll(roles, table, index);

        // Truncating locally leaves the stale replica without the writer's partition and writes no tombstone that
        // could reach the other replicas.
        int writerId = cluster.get(roles.writer).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
        cluster.get(roles.stale).runOnInstance(() -> {
            ColumnFamilyStore.getIfExists(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS)
                             .truncateBlockingWithoutSnapshot();
            assertTrue("Precondition: the stale replica has no copy of the writer's partition",
                       QueryProcessor.executeInternal(format("SELECT * FROM %s.%s WHERE node_id = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                                             SystemDistributedKeyspace.INDEX_BUILD_STATUS), writerId).isEmpty());
        });
        isolateStaleReplica(roles);

        poll(cluster.get(roles.reader));
        assertEquals("The reader dropped the writer's status when the stale replica lacked its partition",
                     Index.Status.BUILD_FAILED, statusOf(cluster, roles.reader, roles.writer, KEYSPACE, index));
    }

    // On restart, a node republishes its statuses and skips the ones its stored copy already shows. If that read falls
    // back to ONE and reaches a replica that missed the node's latest write, the skipped status leaves the table with
    // the newer value from before the restart.
    @Test
    public void republishAfterStaleReadAtOneRewritesStatus() throws Exception
    {
        String table = "republish_t";
        String index = "republish_idx";
        createIndex(table, index);

        // The writer must not replicate its own partition, or it would serve the read at ONE with the newer value.
        int writer = -1;
        List<Integer> replicas = null;
        for (int candidate = 1; candidate <= cluster.size() && writer < 0; candidate++)
        {
            List<Integer> candidateReplicas = statusReplicas(candidate);
            if (!candidateReplicas.contains(candidate))
            {
                writer = candidate;
                replicas = candidateReplicas;
            }
        }
        assertTrue("Precondition: some node does not replicate its own status partition", writer > 0);
        // A restarting node fetches the log from node 1, the CMS, so node 1 is either the writer or the stale replica.
        int stale = replicas.contains(1) ? 1 : replicas.get(0);
        List<Integer> others = new ArrayList<>(replicas);
        others.remove(Integer.valueOf(stale));
        int reader = others.get(0);
        int writerNode = writer;
        int writerId = cluster.get(writer).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
        assertEquals(Index.Status.BUILD_SUCCEEDED, statusOf(cluster, reader, writer, KEYSPACE, index));

        // The stale replica keeps BUILD_SUCCEEDED while the others take BUILD_FAILED.
        cluster.get(stale).shutdown().get();
        awaitAlive(writer, stale, false);
        markIndexFailed(cluster.get(writer), KEYSPACE, table, index);
        poll(cluster.get(writer));
        poll(cluster.get(reader));
        assertEquals("Precondition: the failure reached the table", Index.Status.BUILD_FAILED, statusOf(cluster, reader, writer, KEYSPACE, index));

        // Restart the writer with only the stale replica of its partition up. Its index comes back BUILD_SUCCEEDED.
        // Dropping the writer's mutations fails that status write, so only the republish could correct the table, and
        // dropping the stale replica's reads keeps its own polls from repairing it. The writer stays up until the stale
        // replica has started, so the CMS is always up when a node starts.
        cluster.filters().verbs(Verb.READ_REQ.id, Verb.RANGE_REQ.id).from(stale).drop();
        cluster.filters().verbs(Verb.MUTATION_REQ.id).from(writer).drop();
        cluster.get(stale).startup();
        awaitAlive(writer, stale, true);
        for (int node : others)
        {
            cluster.get(node).shutdown().get();
            awaitAlive(stale, node, false);
        }
        cluster.get(writer).shutdown().get();
        cluster.get(writer).startup();
        poll(cluster.get(writer));
        assertEquals("Precondition: the writer's index is queryable after restarting", Index.Status.BUILD_SUCCEEDED.name(),
                     cluster.get(writer).callOnInstance(() -> IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), KEYSPACE, index).name()));

        // With every replica back, a retried write could still correct the table.
        // Read at ALL so read repair settles the partition before the reader polls.
        cluster.filters().reset();
        for (int node : others)
            cluster.get(node).startup();
        for (int node : others)
            awaitAlive(writerNode, node, true);
        poll(cluster.get(writer));
        cluster.coordinator(reader).execute(format("SELECT * FROM %s.%s WHERE node_id = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                            ConsistencyLevel.ALL, writerId);
        poll(cluster.get(reader));
        assertEquals("The table kept the writer's status from before its restart", Index.Status.BUILD_SUCCEEDED, statusOf(cluster, reader, writer, KEYSPACE, index));
    }

    private static class Roles
    {
        final int writer;
        final int reader;
        final int stale;
        final List<Integer> others;

        Roles(int writer, int reader, List<Integer> replicas)
        {
            this.writer = writer;
            this.reader = reader;
            this.stale = replicas.stream().filter(n -> n != writer).findFirst().get();
            this.others = new ArrayList<>(replicas);
            this.others.remove(Integer.valueOf(stale));
        }
    }

    private static Roles createIndexAndPickRoles(String table, String index)
    {
        createIndex(table, index);

        Roles roles = null;
        for (int candidate = 1; candidate <= cluster.size() && roles == null; candidate++)
        {
            List<Integer> replicas = statusReplicas(candidate);
            for (int node = 1; node <= cluster.size() && roles == null; node++)
            {
                if (node != candidate && !replicas.contains(node))
                    roles = new Roles(candidate, node, replicas);
            }
        }
        assertTrue("Precondition: some writer has a partition the reader does not replicate", roles != null);
        assertEquals(Index.Status.BUILD_SUCCEEDED, statusOf(cluster, roles.reader, roles.writer, KEYSPACE, index));
        return roles;
    }

    private static void createIndex(String table, String index)
    {
        cluster.schemaChange(format("CREATE TABLE %s.%s (k int PRIMARY KEY, v int)", KEYSPACE, table));
        cluster.schemaChange(format("CREATE INDEX %s ON %s.%s (v) USING 'sai'", index, KEYSPACE, table));
        cluster.forEach(IndexStatusTestBase::poll);
    }

    private static void markWriterFailedAndPoll(Roles roles, String table, String index)
    {
        markIndexFailed(cluster.get(roles.writer), KEYSPACE, table, index);
        poll(cluster.get(roles.writer));
        poll(cluster.get(roles.reader));
        assertEquals("Precondition: the reader sees the failure through QUORUM", Index.Status.BUILD_FAILED, statusOf(cluster, roles.reader, roles.writer, KEYSPACE, index));
    }

    private static void isolateStaleReplica(Roles roles) throws Exception
    {
        for (int node : roles.others)
        {
            cluster.get(node).shutdown().get();
            awaitAlive(roles.reader, node, false);
        }
    }

    // the nodes that replicate the given node's partition of the status table
    private static List<Integer> statusReplicas(int node)
    {
        int nodeId = cluster.get(node).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
        List<String> addresses = cluster.get(1).callOnInstance(() -> {
            EndpointsForToken replicas = StorageService.instance.getNaturalReplicasForToken(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, ByteBufferUtil.bytes(nodeId));
            return replicas.endpointList().stream().map(e -> e.getAddress().getHostAddress()).collect(Collectors.toList());
        });
        List<Integer> replicas = new ArrayList<>();
        for (int i = 1; i <= cluster.size(); i++)
        {
            if (addresses.contains(cluster.get(i).broadcastAddress().getAddress().getHostAddress()))
                replicas.add(i);
        }
        return replicas;
    }

    private static void awaitAlive(int observer, int node, boolean alive)
    {
        InetSocketAddress address = cluster.get(node).broadcastAddress();
        Awaitility.waitAtMost(1, TimeUnit.MINUTES)
                  .until(() -> cluster.get(observer).callOnInstance(() -> FailureDetector.instance.isAlive(InetAddressAndPort.getByAddress(address))) == alive);
    }
}
