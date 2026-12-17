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
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.tcm.ClusterMetadata;

import static java.lang.String.format;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class IndexStatusStaleReplicaTest extends TestBaseImpl
{
    private static final String TABLE = "t";
    private static final String INDEX = "v_idx";
    private static final Pattern REPLICA = Pattern.compile("127\\.0\\.0\\.(\\d+)");

    // A reader whose QUORUM poll fails falls back to ONE. If the only live replica of a writer's partition missed the
    // writer's latest status, the reader must not go back to the older status that replica holds.
    @Test
    public void staleReplicaReadAtOneDoesNotRevertPeerStatus() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(4)
                                           .withConfig(c -> c.with(GOSSIP, NETWORK).set("hinted_handoff_enabled", false).set("index_status_poll_interval", "1h"))
                                           .start()))
        {
            cluster.schemaChange(format("CREATE TABLE %s.%s (k int PRIMARY KEY, v int)", KEYSPACE, TABLE));
            cluster.schemaChange(format("CREATE INDEX %s ON %s.%s (v) USING 'sai'", INDEX, KEYSPACE, TABLE));
            pollAll(cluster);

            // A writer, a reader that is not a replica of the writer's partition, and one of its replicas to isolate.
            int writer = -1, reader = -1;
            List<Integer> replicas = null;
            for (int candidate = 1; candidate <= 4 && reader < 0; candidate++)
            {
                List<Integer> candidateReplicas = statusReplicas(cluster, candidate);
                for (int node = 1; node <= 4; node++)
                {
                    if (node != candidate && !candidateReplicas.contains(node))
                    {
                        writer = candidate;
                        reader = node;
                        replicas = candidateReplicas;
                    }
                }
            }
            assertTrue("Precondition: some writer has a partition the reader does not replicate", reader > 0);
            int writerNode = writer;
            int stale = replicas.stream().filter(n -> n != writerNode).findFirst().get();
            List<Integer> others = new ArrayList<>(replicas);
            others.remove(Integer.valueOf(stale));

            assertEquals(Index.Status.BUILD_SUCCEEDED.name(), statusOf(cluster, reader, writer));

            // The stale replica misses the writer's failure. Hints are off, so it never receives it.
            cluster.get(stale).shutdown().get();
            awaitAlive(cluster, reader, stale, false);
            awaitAlive(cluster, writer, stale, false);
            setQueryable(cluster.get(writer), false);
            poll(cluster.get(writer));
            poll(cluster.get(reader));
            assertEquals("Precondition: the reader sees the failure through QUORUM", Index.Status.BUILD_FAILED.name(), statusOf(cluster, reader, writer));

            // The stale replica's own first poll would read at QUORUM and repair itself. Dropping its read requests
            // makes those reads fall back to ONE, which it serves locally.
            cluster.filters().verbs(Verb.READ_REQ.id, Verb.RANGE_REQ.id).from(stale).drop();

            // Leave the stale replica as the only live replica of the writer's partition, so QUORUM is unavailable.
            cluster.get(stale).startup();
            awaitAlive(cluster, reader, stale, true);
            for (int node : others)
            {
                cluster.get(node).shutdown().get();
                awaitAlive(cluster, reader, node, false);
            }

            poll(cluster.get(reader));
            assertEquals("The reader went back to the stale replica's older status", Index.Status.BUILD_FAILED.name(), statusOf(cluster, reader, writer));
        }
    }

    // the nodes that replicate the given node's partition of the status table
    private static List<Integer> statusReplicas(Cluster cluster, int node)
    {
        int nodeId = cluster.get(node).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
        String output = cluster.get(1).nodetoolResult("getendpoints", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                                      SystemDistributedKeyspace.INDEX_BUILD_STATUS, String.valueOf(nodeId)).getStdout();
        List<Integer> replicas = new ArrayList<>();
        Matcher matcher = REPLICA.matcher(output);
        while (matcher.find())
            replicas.add(Integer.parseInt(matcher.group(1)));
        return replicas;
    }

    private static void setQueryable(IInvokableInstance node, boolean queryable)
    {
        node.runOnInstance(() -> {
            SecondaryIndexManager sim = Schema.instance.getKeyspaceInstance(KEYSPACE).getColumnFamilyStore(TABLE).indexManager;
            Index index = sim.getIndexByName(INDEX);
            if (queryable)
                sim.makeIndexQueryable(index, Index.Status.BUILD_SUCCEEDED);
            else
                sim.makeIndexNonQueryable(index, Index.Status.BUILD_FAILED);
        });
    }

    private static void pollAll(Cluster cluster)
    {
        cluster.forEach(IndexStatusStaleReplicaTest::poll);
    }

    private static void poll(IInvokableInstance node)
    {
        node.runOnInstance(() -> IndexStatusManager.instance.pollForTesting());
    }

    private static String statusOf(Cluster cluster, int observer, int node)
    {
        InetSocketAddress address = cluster.get(node).broadcastAddress();
        return cluster.get(observer).callOnInstance(() -> IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByAddress(address), KEYSPACE, INDEX).name());
    }

    private static void awaitAlive(Cluster cluster, int observer, int node, boolean alive)
    {
        InetSocketAddress address = cluster.get(node).broadcastAddress();
        Awaitility.waitAtMost(1, TimeUnit.MINUTES)
                  .until(() -> cluster.get(observer).callOnInstance(() -> FailureDetector.instance.isAlive(InetAddressAndPort.getByAddress(address))) == alive);
    }
}
