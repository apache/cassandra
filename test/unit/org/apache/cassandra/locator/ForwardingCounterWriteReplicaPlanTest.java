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

package org.apache.cassandra.locator;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.CassandraTestBase;
import org.apache.cassandra.CassandraTestBase.DisableMBeanRegistration;
import org.apache.cassandra.CassandraTestBase.PrepareServerNoRegister;
import org.apache.cassandra.CassandraTestBase.UseMurmur3Partitioner;
import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.locator.ReplicaUtils.tk;
import static org.apache.cassandra.service.accord.AccordTopologyUtils.ep;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Exercises the {@code maybePickNewLeader} function built by {@link ReplicaPlans#forForwardingCounterWrite}: when the
 * plan is recomputed against new cluster metadata, the original leader must be kept as long as it is still a replica
 * for the token, and the leader supplier must only be consulted when the original leader is no longer a replica.
 */
@PrepareServerNoRegister
@DisableMBeanRegistration
@UseMurmur3Partitioner
public class ForwardingCounterWriteReplicaPlanTest extends CassandraTestBase
{
    private static final String KEYSPACE = "counter_forward_ks";

    private static final InetAddressAndPort N100 = ep(1);
    private static final InetAddressAndPort N200 = ep(2);
    private static final InetAddressAndPort N300 = ep(3);
    private static final InetAddressAndPort N400 = ep(4);
    private static final InetAddressAndPort N50 = ep(5);
    private static final InetAddressAndPort N250 = ep(6);

    // with RF=2 and nodes at 100,200,300,400, token 150 is replicated on {200, 300}
    private static final Token TOKEN = tk(150);

    private Keyspace keyspace;

    @Before
    public void setup()
    {
        ClusterMetadataTestHelper.addEndpoint(N100, tk(100));
        ClusterMetadataTestHelper.addEndpoint(N200, tk(200));
        ClusterMetadataTestHelper.addEndpoint(N300, tk(300));
        ClusterMetadataTestHelper.addEndpoint(N400, tk(400));
        ClusterMetadataTestHelper.createKeyspace("CREATE KEYSPACE " + KEYSPACE + " WITH REPLICATION = " +
                                                 "{'class' : 'NetworkTopologyStrategy', 'dc1' : 2}");
        keyspace = Keyspace.open(KEYSPACE);
        assertThat(readReplicas(ClusterMetadata.current()).endpoints()).containsExactlyInAnyOrder(N200, N300);
    }

    @After
    public void teardown()
    {
        ServerTestUtils.resetCMS();
    }

    @Test
    public void testInitialPlanUsesLeaderWithoutCallingSupplier()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        RecordingSupplier supplier = new RecordingSupplier();

        ReplicaPlan.ForWrite plan = ReplicaPlans.forForwardingCounterWrite(metadata, keyspace, TOKEN, leader(metadata, N300), supplier);

        assertThat(plan.contacts().endpoints()).containsExactly(N300);
        assertThat(plan.liveAndDown().endpoints()).containsExactly(N300);
        assertThat(supplier.invocations).isEmpty();
    }

    @Test
    public void testRecomputeKeepsLeaderWhenStillReplica()
    {
        ClusterMetadata before = ClusterMetadata.current();
        RecordingSupplier supplier = new RecordingSupplier();
        ReplicaPlan.ForWrite plan = ReplicaPlans.forForwardingCounterWrite(before, keyspace, TOKEN, leader(before, N300), supplier);

        // a join which doesn't touch the range containing TOKEN - epoch changes, replicas for TOKEN don't
        ClusterMetadataTestHelper.addEndpoint(N50, tk(50));
        ClusterMetadata after = ClusterMetadata.current();
        assertThat(after.epoch).isGreaterThan(before.epoch);
        assertThat(readReplicas(after).endpoints()).containsExactlyInAnyOrder(N200, N300);

        ReplicaPlan.ForWrite recomputed = plan.recompute.apply(after);
        assertThat(recomputed.contacts().endpoints()).containsExactly(N300);
        assertThat(supplier.invocations).isEmpty();

        plan.collectSuccess(N300);
        assertThat(plan.stillAppliesTo(after)).isTrue();
        assertThat(supplier.invocations).isEmpty();
    }

    @Test
    public void testRecomputeKeepsLeaderWhenReplicaSetChangesButLeaderRemains()
    {
        ClusterMetadata before = ClusterMetadata.current();
        RecordingSupplier supplier = new RecordingSupplier();
        // leader is N200, the first replica for TOKEN
        ReplicaPlan.ForWrite plan = ReplicaPlans.forForwardingCounterWrite(before, keyspace, TOKEN, leader(before, N200), supplier);

        // N250 joins, TOKEN is now replicated on {200, 250} - N300 is gone, but the leader N200 remains
        ClusterMetadataTestHelper.addEndpoint(N250, tk(250));
        ClusterMetadata after = ClusterMetadata.current();
        assertThat(readReplicas(after).endpoints()).containsExactlyInAnyOrder(N200, N250);

        ReplicaPlan.ForWrite recomputed = plan.recompute.apply(after);
        assertThat(recomputed.contacts().endpoints()).containsExactly(N200);
        assertThat(supplier.invocations).isEmpty();

        // leader didn't change, so the plan still applies even before getting a response
        assertThat(plan.stillAppliesTo(after)).isTrue();
        plan.collectSuccess(N200);
        assertThat(plan.stillAppliesTo(after)).isTrue();
        assertThat(supplier.invocations).isEmpty();
    }

    @Test
    public void testRecomputePicksNewLeaderWhenLeaderNoLongerReplica()
    {
        ClusterMetadata before = ClusterMetadata.current();
        RecordingSupplier supplier = new RecordingSupplier();
        ReplicaPlan.ForWrite plan = ReplicaPlans.forForwardingCounterWrite(before, keyspace, TOKEN, leader(before, N300), supplier);
        assertThat(supplier.invocations).isEmpty();

        // N250 joins, TOKEN is now replicated on {200, 250} - the leader N300 is no longer a replica
        ClusterMetadataTestHelper.addEndpoint(N250, tk(250));
        ClusterMetadata after = ClusterMetadata.current();
        assertThat(readReplicas(after).endpoints()).containsExactlyInAnyOrder(N200, N250);

        ReplicaPlan.ForWrite recomputed = plan.recompute.apply(after);
        assertThat(supplier.invocations).containsExactly(after.epoch.getEpoch());
        assertThat(recomputed.contacts().endpoints()).hasSize(1);
        InetAddressAndPort newLeader = recomputed.contacts().endpoints().iterator().next();
        assertThat(newLeader).isNotEqualTo(N300);
        assertThat(readReplicas(after).endpoints()).contains(newLeader);

        // the write was sent to (and acked by) N300, which is no longer a replica, so the plan must not apply
        plan.collectSuccess(N300);
        assertThatThrownBy(() -> plan.stillAppliesTo(after))
            .isInstanceOf(IllegalStateException.class)
            .hasMessageContaining("the ring has changed");
        assertThat(supplier.invocations).hasSize(2);
    }

    private EndpointsForToken readReplicas(ClusterMetadata metadata)
    {
        return metadata.placement(keyspace.getMetadata().params.replication).reads.forToken(TOKEN).get();
    }

    private Replica leader(ClusterMetadata metadata, InetAddressAndPort endpoint)
    {
        Replica leader = readReplicas(metadata).byEndpoint().get(endpoint);
        assertThat(leader).isNotNull();
        return leader;
    }

    /**
     * Records the epochs it was invoked with and returns the first read replica for TOKEN in the given metadata
     */
    private class RecordingSupplier implements Function<ClusterMetadata, Replica>
    {
        final List<Long> invocations = new ArrayList<>();

        @Override
        public Replica apply(ClusterMetadata metadata)
        {
            invocations.add(metadata.epoch.getEpoch());
            return readReplicas(metadata).get(0);
        }
    }
}
