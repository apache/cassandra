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

package org.apache.cassandra.distributed.upgrade;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadataService;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

public class MixedModeIndexStatusPropagationTest extends UpgradeTestBase
{
    private static final String KS = "index_status_upgrade";
    private static final String TABLE = "t";
    private static final String INDEX = "v_idx";
    private static final String INDEXED_SELECT = format("SELECT * FROM %s.%s WHERE v = 0", KS, TABLE);
    private static final String SUCCEEDED = "BUILD_SUCCEEDED";
    private static final String FAILED = "BUILD_FAILED";
    private static final int NODES = 3;
    // nodes are upgraded in order, so the last node stays on 5.0 until the cluster upgrade completes
    private static final int OLD_NODE = NODES;

    @Test
    public void indexStatusPropagatesAcrossUpgradeAndCMSInitialization() throws Throwable
    {
        new TestCase()
        .nodes(NODES)
        .nodesToUpgradeOrdered(1, 2, 3)
        .singleUpgradeToCurrentFrom(v50)
        .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK))
        .setup(cluster -> {
            // reads are expected to fail while the routing checks wait for status to propagate
            cluster.setUncaughtExceptionsFilter(t -> t.getClass().getName().endsWith("ReadFailureException"));
            cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}", KS, NODES));
            cluster.schemaChange(format("CREATE TABLE %s.%s (k int PRIMARY KEY, v int)", KS, TABLE));
            cluster.schemaChange(format("CREATE INDEX %s ON %s.%s (v) USING 'sai'", INDEX, KS, TABLE));
        })
        // A long interval keeps the scheduled poll from switching upgraded nodes to the table. Tests poll explicitly instead.
        .runBeforeNodeRestart((cluster, node) -> cluster.get(node).config().set("index_status_poll_interval", "1h"))
        .runAfterNodeUpgrade((cluster, node) -> {
            if (node != OLD_NODE)
                assertMixedModeGossip(cluster, node);
        })
        .runAfterClusterUpgrade(cluster -> {
            assertAllInGossipMode(cluster);
            assertGossipBeforeCMSInitialization(cluster);

            cluster.get(1).nodetoolResult("cms", "initialize").asserts().success();
            awaitAllLeftGossipMode(cluster);

            assertSwitchToTable(cluster);
            assertLateGossipIgnored(cluster);
            assertEnableGossipDoesNotRepublish(cluster);
            assertRestartRemovesGossip(cluster);
            assertTablePropagation(cluster, 1);
        })
        .run();
    }

    // Lambdas only run on upgraded nodes, since 5.0 instances cannot load this class. A 5.0 node's view is observed
    // through its routing of an indexed query instead.
    private static void assertMixedModeGossip(UpgradeableCluster cluster, int upgraded)
    {
        // Upgraded nodes must parse the 5.0 nodes' gossip payloads.
        for (int replica = 1; replica <= NODES; replica++)
            awaitStatusOnUpgraded(cluster, upgraded, replica, SUCCEEDED);

        // An upgraded node's status reaches both upgraded and 5.0 nodes over gossip.
        setQueryable(cluster, upgraded, false);
        awaitStatusOnUpgraded(cluster, upgraded, upgraded, FAILED);
        awaitRoutingFailsOn(cluster, OLD_NODE, upgraded);

        setQueryable(cluster, upgraded, true);
        awaitStatusOnUpgraded(cluster, upgraded, upgraded, SUCCEEDED);
        awaitRoutingSucceeds(cluster, OLD_NODE);

    }

    // Every node is on 6.0, but NodeIds may differ between nodes until the CMS is initialized, so status stays in gossip.
    private static void assertGossipBeforeCMSInitialization(UpgradeableCluster cluster)
    {
        setQueryable(cluster, 3, false);
        awaitStatusOnUpgraded(cluster, NODES, 3, FAILED);
        setQueryable(cluster, 3, true);
        awaitStatusOnUpgraded(cluster, NODES, 3, SUCCEEDED);
    }

    // CMS initialization runs each node's pre-join index tasks, which can change a status, so the state the switch has
    // to handle is set up after it.
    private static void assertSwitchToTable(UpgradeableCluster cluster)
    {
        // After initialization, a change goes to the table before any reader has switched to it.
        setQueryable(cluster, 2, false);
        poll(cluster, 2);

        // Node 1 reads node 2's failure at its switch, and keeps node 3's gossiped status until node 3 republishes.
        poll(cluster, 1);
        assertThat(statusOf(cluster, 1, 2)).isEqualTo(FAILED);
        assertThat(statusOf(cluster, 1, 3)).isEqualTo(SUCCEEDED);

        pollAfterWriteOn(cluster, 3);
        assertStatusEverywhere(cluster, 2, FAILED);
        awaitRoutingFailsOn(cluster, 1, 2);

        setQueryable(cluster, 2, true);
        pollAfterWriteOn(cluster, 2);
        assertStatusEverywhere(cluster, 2, SUCCEEDED);
    }

    private static void assertLateGossipIgnored(UpgradeableCluster cluster)
    {
        // Gossip that arrives after a node reads peer status from the table must not override it.
        String stale = injectIndexStatusGossip(cluster, 2, FAILED);
        awaitIndexStatusGossip(cluster, 1, 2, stale);
        assertThat(statusOf(cluster, 1, 2)).isEqualTo(SUCCEEDED);
    }

    private static void assertEnableGossipDoesNotRepublish(UpgradeableCluster cluster)
    {
        int versionBefore = indexStatusGossipVersion(cluster, 3, 3);
        cluster.get(3).nodetoolResult("disablegossip").asserts().success();
        cluster.get(3).nodetoolResult("enablegossip").asserts().success();
        // a republish would be scheduled asynchronously, so the version has to hold for a while
        Awaitility.await().during(5, TimeUnit.SECONDS).atMost(10, TimeUnit.SECONDS).until(() -> indexStatusGossipVersion(cluster, 3, 3) == versionBefore);
    }

    private static void assertRestartRemovesGossip(UpgradeableCluster cluster) throws Exception
    {
        // Node 1 gossiped index status before CMS initialization. Restarting in table mode removes it everywhere.
        assertThat(indexStatusGossipVersion(cluster, 2, 1)).as("node 2's gossip of node 1's index status").isNotEqualTo(-1);
        cluster.get(1).shutdown().get();
        cluster.get(1).startup();
        for (int observer = 1; observer <= NODES; observer++)
        {
            int o = observer;
            Awaitility.waitAtMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertThat(indexStatusGossipVersion(cluster, o, 1)).isEqualTo(-1));
        }
        pollAfterWriteOn(cluster, 1);
        assertStatusEverywhere(cluster, 1, SUCCEEDED);
    }

    private static void assertTablePropagation(UpgradeableCluster cluster, int node)
    {
        int coordinator = node % NODES + 1;

        setQueryable(cluster, node, false);
        pollAfterWriteOn(cluster, node);
        assertStatusEverywhere(cluster, node, FAILED);
        awaitRoutingFailsOn(cluster, coordinator, node);

        setQueryable(cluster, node, true);
        pollAfterWriteOn(cluster, node);
        assertStatusEverywhere(cluster, node, SUCCEEDED);
    }

    // Polling the writer first waits for its queued table write, since both run on the same executor.
    private static void pollAfterWriteOn(UpgradeableCluster cluster, int writer)
    {
        poll(cluster, writer);
        for (int node = 1; node <= NODES; node++)
            poll(cluster, node);
    }

    private static void poll(UpgradeableCluster cluster, int node)
    {
        invokable(cluster, node).runOnInstance(() -> IndexStatusManager.instance.pollForTesting());
    }

    private static void awaitRoutingFailsOn(UpgradeableCluster cluster, int coordinator, int failedReplica)
    {
        String expected = "INDEX_NOT_AVAILABLE from " + cluster.get(failedReplica).broadcastAddress().getAddress();
        Awaitility.waitAtMost(1, TimeUnit.MINUTES).until(() -> {
            String failure = routingFailure(cluster, coordinator);
            return failure != null && failure.contains(expected);
        });
    }

    private static void awaitRoutingSucceeds(UpgradeableCluster cluster, int coordinator)
    {
        Awaitility.waitAtMost(1, TimeUnit.MINUTES).until(() -> routingFailure(cluster, coordinator) == null);
    }

    // the messages of the failure's cause chain, or null if an indexed read at ALL succeeds
    private static String routingFailure(UpgradeableCluster cluster, int coordinator)
    {
        try
        {
            cluster.coordinator(coordinator).execute(INDEXED_SELECT, ConsistencyLevel.ALL);
            return null;
        }
        catch (Throwable t)
        {
            StringBuilder messages = new StringBuilder();
            for (Throwable cause = t; cause != null; cause = cause.getCause())
                messages.append(cause.getMessage()).append('\n');
            return messages.toString();
        }
    }

    private static void setQueryable(UpgradeableCluster cluster, int node, boolean queryable)
    {
        invokable(cluster, node).runOnInstance(() -> {
            ColumnFamilyStore cfs = Schema.instance.getKeyspaceInstance(KS).getColumnFamilyStore(TABLE);
            SecondaryIndexManager sim = cfs.indexManager;
            Index index = sim.getIndexByName(INDEX);
            if (queryable)
                sim.makeIndexQueryable(index, Index.Status.BUILD_SUCCEEDED);
            else
                sim.makeIndexNonQueryable(index, Index.Status.BUILD_FAILED);
        });
    }

    // nodes 1..upgraded are on the current version
    private static void awaitStatusOnUpgraded(UpgradeableCluster cluster, int upgraded, int replica, String expected)
    {
        for (int observer = 1; observer <= upgraded; observer++)
        {
            int o = observer;
            Awaitility.waitAtMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertThat(statusOf(cluster, o, replica)).isEqualTo(expected));
        }
    }

    private static void assertStatusEverywhere(UpgradeableCluster cluster, int replica, String expected)
    {
        for (int observer = 1; observer <= NODES; observer++)
            assertThat(statusOf(cluster, observer, replica)).as("node %d's view of node %d", observer, replica).isEqualTo(expected);
    }

    private static String statusOf(UpgradeableCluster cluster, int observer, int replica)
    {
        InetSocketAddress address = cluster.get(replica).broadcastAddress();
        return invokable(cluster, observer).callOnInstance(() -> IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByAddress(address), KS, INDEX).name());
    }

    private static String injectIndexStatusGossip(UpgradeableCluster cluster, int node, String status)
    {
        return invokable(cluster, node).callOnInstance(() -> {
            String value = IndexStatusManager.toSerializedFormat(Collections.singletonMap(KS + '.' + INDEX, Index.Status.valueOf(status)));
            Gossiper.instance.addLocalApplicationState(ApplicationState.INDEX_STATUS, StorageService.instance.valueFactory.indexStatus(value));
            return value;
        });
    }

    private static void awaitIndexStatusGossip(UpgradeableCluster cluster, int observer, int replica, String expected)
    {
        InetSocketAddress address = cluster.get(replica).broadcastAddress();
        Awaitility.waitAtMost(1, TimeUnit.MINUTES).until(() -> invokable(cluster, observer).callOnInstance(() -> {
            VersionedValue value = indexStatusGossipFor(address);
            return value != null && expected.equals(value.value);
        }));
    }

    // -1 when the replica has no index status in the observer's gossip state
    private static int indexStatusGossipVersion(UpgradeableCluster cluster, int observer, int replica)
    {
        InetSocketAddress address = cluster.get(replica).broadcastAddress();
        return invokable(cluster, observer).callOnInstance(() -> {
            VersionedValue value = indexStatusGossipFor(address);
            return value == null ? -1 : value.version;
        });
    }

    // runs on an instance
    private static VersionedValue indexStatusGossipFor(InetSocketAddress address)
    {
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(InetAddressAndPort.getByAddress(address));
        return state == null ? null : state.getApplicationState(ApplicationState.INDEX_STATUS);
    }

    private static void assertAllInGossipMode(UpgradeableCluster cluster)
    {
        for (int node = 1; node <= NODES; node++)
            assertThat(cmsState(cluster, node)).isEqualTo("GOSSIP");
    }

    private static void awaitAllLeftGossipMode(UpgradeableCluster cluster)
    {
        for (int node = 1; node <= NODES; node++)
        {
            int n = node;
            Awaitility.waitAtMost(1, TimeUnit.MINUTES).until(() -> !"GOSSIP".equals(cmsState(cluster, n)));
        }
    }

    private static String cmsState(UpgradeableCluster cluster, int node)
    {
        return invokable(cluster, node).callOnInstance(() -> ClusterMetadataService.state().name());
    }

    private static IInvokableInstance invokable(UpgradeableCluster cluster, int node)
    {
        return (IInvokableInstance) cluster.get(node);
    }
}
