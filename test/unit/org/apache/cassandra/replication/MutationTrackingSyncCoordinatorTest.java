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
package org.apache.cassandra.replication;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.ScheduledExecutorPlus;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.repair.RepairJobDesc;
import org.apache.cassandra.repair.SharedContext;
import org.apache.cassandra.repair.messages.MutationTrackingSyncResponse;
import org.apache.cassandra.replication.MutationTrackingService.KeyspaceShards;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;
import org.apache.cassandra.tcm.ownership.VersionedEndpoints;
import org.apache.cassandra.utils.TimeUUID;

import static org.apache.cassandra.replication.MutationTrackingService.TestAccess.setKeyspaceShardsUnsafe;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

public class MutationTrackingSyncCoordinatorTest
{
    private static final Range<Token> FULL_RANGE = new Range<>(new Murmur3Partitioner.LongToken(Long.MIN_VALUE),
                                                               new Murmur3Partitioner.LongToken(Long.MAX_VALUE));
    private static final InetAddressAndPort NODE2 = InetAddressAndPort.getByNameUnchecked("127.0.0.2");
    private static final InetAddressAndPort NODE3 = InetAddressAndPort.getByNameUnchecked("127.0.0.3");
    private static final CoordinatorLogId LOG_ID = new CoordinatorLogId(1, 0);

    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static Offsets.Immutable offsetsOf(CoordinatorLogId logId, int... values)
    {
        Offsets.Mutable mutable = new Offsets.Mutable(logId);
        mutable.add(values);
        return Offsets.Immutable.copy(mutable);
    }

    private static SharedContext mockSharedContext()
    {
        SharedContext ctx = mock(SharedContext.class);
        when(ctx.messaging()).thenReturn(mock(MessageDelivery.class));
        when(ctx.optionalTasks()).thenReturn(mock(ScheduledExecutorPlus.class));
        return ctx;
    }

    private static Shard registerTestShard(String keyspace,
                                           List<InetAddressAndPort> remoteReplicas,
                                           Map<CoordinatorLogId, Offsets.Immutable> localWitnessed,
                                           AtomicReference<Map<CoordinatorLogId, Offsets.Immutable>> reconciledRef)
    {
        Shard shard = spy(new Shard(1,
                                    keyspace,
                                    FULL_RANGE,
                                    new Participants(List.of(1, 2, 3)),
                                    () -> CoordinatorLogId.asLong(1, 0),
                                    (s, l) -> {}));
        doReturn(remoteReplicas).when(shard).remoteReplicas();
        doReturn(localWitnessed).when(shard).collectUnionOfWitnessedOffsetsPerLog(null);
        doAnswer(inv -> reconciledRef.get()).when(shard).collectReconciledOffsetsPerLog(null);

        KeyspaceShards keyspaceShards = new KeyspaceShards(
            keyspace,
            Map.of(FULL_RANGE, shard),
            new ReplicaGroups(Map.of(FULL_RANGE, VersionedEndpoints.forRange(Epoch.EMPTY, EndpointsForRange.empty(FULL_RANGE))))
        );
        setKeyspaceShardsUnsafe(MutationTrackingService.instance(), keyspace, keyspaceShards);
        return shard;
    }

    private static RepairJobDesc createDesc(String keyspace)
    {
        return new RepairJobDesc(TimeUUID.Generator.nextTimeUUID(),
                                 TimeUUID.Generator.nextTimeUUID(),
                                 keyspace,
                                 "",
                                 List.of(FULL_RANGE));
    }

    private static void assertNotCompleted(MutationTrackingSyncCoordinator coordinator)
    {
        coordinator.cancel();
        try
        {
            coordinator.awaitCompletion();
            fail("Sync coordinator completed before all target offsets were reconciled");
        }
        catch (Exception expected)
        {
            Throwable cause = expected.getCause() != null ? expected.getCause() : expected;
            assertTrue("Expected cancellation, got: " + cause,
                       cause.getMessage() != null && cause.getMessage().contains("cancelled"));
        }
    }

    @Test
    public void syncResponseMergesWithLocalTargets()
    {
        String keyspace = "sync_merge_local_ks";
        AtomicReference<Map<CoordinatorLogId, Offsets.Immutable>> reconciledRef =
            new AtomicReference<>(Map.of(LOG_ID, offsetsOf(LOG_ID, 0)));

        registerTestShard(keyspace,
                          List.of(NODE2),
                          Map.of(LOG_ID, offsetsOf(LOG_ID, 0, 1)),
                          reconciledRef);

        RepairJobDesc desc = createDesc(keyspace);
        MutationTrackingSyncCoordinator coordinator =
            new MutationTrackingSyncCoordinator(mockSharedContext(), desc, null, null);
        try
        {
            coordinator.start();

            MutationTrackingSyncResponse responseFromNode2 =
                new MutationTrackingSyncResponse(desc, Map.of(FULL_RANGE, Map.of(LOG_ID, offsetsOf(LOG_ID, 0))));
            coordinator.onSyncResponse(NODE2, responseFromNode2);

            Offsets.Immutable target = coordinator.getCapturedTargets().get(LOG_ID);
            assertNotNull(target);
            assertTrue("Target should retain offset 0", target.contains(0));
            assertTrue("Target should retain locally captured offset 1", target.contains(1));

            assertNotCompleted(coordinator);
        }
        finally
        {
            coordinator.cancel();
        }
    }

    @Test
    public void syncResponsesMergeAcrossParticipants()
    {
        String keyspace = "sync_merge_remote_ks";
        AtomicReference<Map<CoordinatorLogId, Offsets.Immutable>> reconciledRef =
            new AtomicReference<>(Map.of(LOG_ID, offsetsOf(LOG_ID, 0, 2)));

        registerTestShard(keyspace,
                          List.of(NODE2, NODE3),
                          Map.of(),
                          reconciledRef);

        RepairJobDesc desc = createDesc(keyspace);
        MutationTrackingSyncCoordinator coordinator =
            new MutationTrackingSyncCoordinator(mockSharedContext(), desc, null, null);
        try
        {
            coordinator.start();

            MutationTrackingSyncResponse responseFromNode2 =
                new MutationTrackingSyncResponse(desc, Map.of(FULL_RANGE, Map.of(LOG_ID, offsetsOf(LOG_ID, 0, 1))));
            MutationTrackingSyncResponse responseFromNode3 =
                new MutationTrackingSyncResponse(desc, Map.of(FULL_RANGE, Map.of(LOG_ID, offsetsOf(LOG_ID, 0, 2))));

            coordinator.onSyncResponse(NODE2, responseFromNode2);
            coordinator.onSyncResponse(NODE3, responseFromNode3);

            Offsets.Immutable target = coordinator.getCapturedTargets().get(LOG_ID);
            assertNotNull(target);
            assertTrue(target.contains(0));
            assertTrue(target.contains(1));
            assertTrue(target.contains(2));

            assertNotCompleted(coordinator);
        }
        finally
        {
            coordinator.cancel();
        }
    }
}
