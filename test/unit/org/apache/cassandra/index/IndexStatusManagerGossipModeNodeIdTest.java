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

package org.apache.cassandra.index;

import java.net.UnknownHostException;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.HeartBeatState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.StubClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static java.lang.String.format;
import static org.apache.cassandra.tcm.compatibility.GossipHelper.fromEndpointStates;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class IndexStatusManagerGossipModeNodeIdTest extends CQLTester
{
    private static final String KS = "ks";
    private static final String INDEX = "idx";

    private ClusterMetadataService original;

    @After
    public void restore()
    {
        if (original != null)
        {
            ClusterMetadataService.unsetInstance();
            ClusterMetadataService.setInstance(original);
        }
        for (int id = 1; id <= 4; id++)
            QueryProcessor.executeInternal(format("DELETE FROM %s.%s WHERE node_id = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS), id);
    }

    // Before CMS initialization, a node numbers the cluster from its gossip view each time it starts, so a restart with
    // a different view can change its NodeId and give the old one to another node. The views here differ by a LEFT
    // endpoint whose host id sorts first. Any endpoint one view counts and the other does not will have the same
    // effect. After CMS initialization, every node uses the same NodeIds.
    @Test
    public void peerStatusIsAttributedToItsOwnerAcrossCMSInitialization() throws UnknownHostException
    {
        IPartitioner partitioner = DatabaseDescriptor.getPartitioner();
        VersionedValue.VersionedValueFactory values = new VersionedValue.VersionedValueFactory(partitioner);
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort node2 = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort node3 = InetAddressAndPort.getByName("127.0.0.3");
        InetAddressAndPort decommissioned = InetAddressAndPort.getByName("127.0.0.4");

        // The decommissioned node's host id sorts first, so counting it shifts every other node's NodeId. The high half
        // is nonzero because a zero high half reads as a legacy NodeId.
        Map<InetAddressAndPort, EndpointState> afterExpiry = new HashMap<>();
        afterExpiry.put(self, endpointState(values, self, token(partitioner, 1), new UUID(1, 1), values.normal(Collections.singleton(token(partitioner, 1)))));
        afterExpiry.put(node2, endpointState(values, node2, token(partitioner, 2), new UUID(1, 2), values.normal(Collections.singleton(token(partitioner, 2)))));
        afterExpiry.put(node3, endpointState(values, node3, token(partitioner, 3), new UUID(1, 3), values.normal(Collections.singleton(token(partitioner, 3)))));
        Map<InetAddressAndPort, EndpointState> beforeExpiry = new HashMap<>(afterExpiry);
        beforeExpiry.put(decommissioned, endpointState(values, decommissioned, token(partitioner, 4), new UUID(1, 0),
                                                       values.left(Collections.singleton(token(partitioner, 4)), System.currentTimeMillis() + 60_000)));

        DistributedSchema noSchema = new DistributedSchema(Keyspaces.NONE);
        Directory directoryBeforeRestart = fromEndpointStates(beforeExpiry, partitioner, noSchema).directory;
        Directory directoryAfterRestart = fromEndpointStates(afterExpiry, partitioner, noSchema).directory;
        ClusterMetadata real = ClusterMetadata.current();
        ClusterMetadata beforeRestart = withDirectory(real, directoryBeforeRestart, Epoch.UPGRADE_GOSSIP);
        ClusterMetadata afterRestart = withDirectory(real, directoryAfterRestart, Epoch.UPGRADE_GOSSIP);
        assertEquals("Precondition: this node's id before restarting is node 2's id after", afterRestart.directory.peerId(node2), beforeRestart.myNodeId());
        assertNotEquals("Precondition: restarting changes this node's id", afterRestart.myNodeId(), beforeRestart.myNodeId());

        // The stub's log must start from an empty epoch.
        StubClusterMetadataService stub = StubClusterMetadataService.forTesting(withDirectory(real, directoryBeforeRestart, Epoch.EMPTY));
        original = ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(stub);

        // Before CMS initialization: this node's index fails, then it restarts with the new numbering.
        stub.setMetadata(beforeRestart);
        assertEquals(ClusterMetadataService.State.GOSSIP, ClusterMetadataService.state());
        IndexStatusManager.instance.propagateLocalIndexStatus(KS, INDEX, Index.Status.BUILD_FAILED);
        IndexStatusManager.instance.pollForTesting(); // runs after any write queued above
        // A restart loses what this node held in memory under its old id.
        IndexStatusManager.instance.peerIndexStatus.remove(beforeRestart.myNodeId());
        stub.setMetadata(afterRestart);
        IndexStatusManager.instance.pollForTesting();
        assertNotEquals("Node 2 should not inherit this node's failure from before its restart",
                        Index.Status.BUILD_FAILED, IndexStatusManager.instance.getIndexStatus(node2, KS, INDEX));

        // After CMS initialization, NodeIds are shared and status travels through the table.
        stub.setMetadata(withDirectory(real, directoryAfterRestart, real.epoch));
        assertNotEquals(ClusterMetadataService.State.GOSSIP, ClusterMetadataService.state());
        IndexStatusManager.instance.propagateLocalIndexStatus(KS, INDEX, Index.Status.BUILD_FAILED);
        SystemDistributedKeyspace.updateIndexStatus(afterRestart.directory.peerId(node2), KS, INDEX, Index.Status.BUILD_FAILED);
        IndexStatusManager.instance.pollForTesting();
        assertTrue("This node's status should be in the table under its shared id",
                   SystemDistributedKeyspace.readNodeIndexStatuses(afterRestart.myNodeId()).statuses.containsKey(KS + '.' + INDEX));
        assertEquals(Index.Status.BUILD_FAILED, IndexStatusManager.instance.getIndexStatus(node2, KS, INDEX));
        assertNotEquals(Index.Status.BUILD_FAILED, IndexStatusManager.instance.getIndexStatus(node3, KS, INDEX));
    }

    // Statuses set before this node has an id wait for the first poll cycle. A status set after registration but before
    // that cycle is newer, so adopting the waiting statuses must not overwrite it.
    @Test
    public void statusSetAfterRegistrationIsNotOverwrittenByEarlierStatus()
    {
        String index = "pending_idx";
        ClusterMetadata real = ClusterMetadata.current();
        NodeId self = real.myNodeId();
        InetAddressAndPort selfAddress = FBUtilities.getBroadcastAddressAndPort();
        ClusterMetadata unregistered = withDirectory(real, Directory.EMPTY, Epoch.UPGRADE_GOSSIP);

        StubClusterMetadataService stub = StubClusterMetadataService.forTesting(withDirectory(real, Directory.EMPTY, Epoch.EMPTY));
        original = ClusterMetadataService.unsetInstance();
        ClusterMetadataService.setInstance(stub);
        try
        {
            // Before registration, as on a node's first start. The poll leaves table mode, so the next cycle switches back.
            stub.setMetadata(unregistered);
            assertEquals(NodeId.UNREGISTERED, ClusterMetadata.current().myNodeId());
            IndexStatusManager.instance.pollForTesting();
            IndexStatusManager.instance.propagateLocalIndexStatus(KS, index, Index.Status.FULL_REBUILD_STARTED);

            // Registered, but the first poll cycle has not run yet. The index finishes building.
            stub.setMetadata(real);
            IndexStatusManager.instance.propagateLocalIndexStatus(KS, index, Index.Status.BUILD_SUCCEEDED);

            // The first cycle adopts the statuses set before registration and republishes.
            IndexStatusManager.instance.pollForTesting();

            // The table and in-memory statuses should agree:
            assertEquals(Index.Status.BUILD_SUCCEEDED, IndexStatusManager.instance.getIndexStatus(selfAddress, KS, index));
            assertEquals(Index.Status.BUILD_SUCCEEDED, SystemDistributedKeyspace.readNodeIndexStatuses(self).statuses.get(KS + '.' + index));
        }
        finally
        {
            Map<String, Index.Status> local = IndexStatusManager.instance.peerIndexStatus.get(self);
            if (local != null)
                local.remove(KS + '.' + index);
            QueryProcessor.executeInternal(format("DELETE FROM %s.%s WHERE node_id = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS), self.id());
        }
    }

    // The directory decides NodeIds and versions. The real placements keep table reads and writes on this node.
    private static ClusterMetadata withDirectory(ClusterMetadata real, Directory directory, Epoch epoch)
    {
        return new ClusterMetadata(epoch, real.partitioner, real.schema, directory, real.tokenMap, real.placements(), real.accordNodeInfos,
                                   real.lockedRanges, real.inProgressSequences, real.consensusMigrationState, real.extensions, real.cmsMembership);
    }

    private static EndpointState endpointState(VersionedValue.VersionedValueFactory values, InetAddressAndPort address, Token token, UUID hostId, VersionedValue status)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.STATUS_WITH_PORT, status);
        states.put(ApplicationState.TOKENS, values.tokens(Collections.singleton(token)));
        states.put(ApplicationState.HOST_ID, values.hostId(hostId));
        states.put(ApplicationState.DC, values.datacenter("datacenter1"));
        states.put(ApplicationState.RACK, values.rack("rack1"));
        states.put(ApplicationState.RELEASE_VERSION, values.releaseVersion("6.0.0"));
        states.put(ApplicationState.NATIVE_ADDRESS_AND_PORT, values.nativeaddressAndPort(address));
        states.put(ApplicationState.INTERNAL_ADDRESS_AND_PORT, values.internalAddressAndPort(address));
        return new EndpointState(new HeartBeatState(1, 1), states);
    }

    private static Token token(IPartitioner partitioner, int i)
    {
        return partitioner.getToken(ByteBufferUtil.bytes(i));
    }
}
