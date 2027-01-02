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

package org.apache.cassandra.service.reads;

import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.locator.ReplicaUtils.full;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * CASSANDRA-20743: the speculative retry threshold sample must not include the time spent waiting before speculating,
 * nor responses that arrive after the read already has enough of them. A slow original response that arrives
 * after speculating but before the speculated one still counts in full.
 */
public class ReadCallbackSpeculationLatencyTest extends AbstractReadResponseTest
{
    private static final long PAUSE_MS = 200;

    private SinglePartitionReadCommand command;
    private PartitionUpdate data;

    @Before
    public void setUpCommand()
    {
        command = SinglePartitionReadCommand.fullPartitionRead(cfm, nowInSec, dk);
        data = PartitionUpdate.emptyUpdate(cfm, dk);
    }

    @Test
    public void speculatedResponseIsTimedFromItsOwnRequest()
    {
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = callback();
        callback.markRequestsSent();
        callback.onResponse(response(command, EP1, iter(data), false));

        // the coordinator waits before speculating; that wait must not end up in the sample
        Uninterruptibles.sleepUninterruptibly(PAUSE_MS, TimeUnit.MILLISECONDS);
        callback.markSpeculated(EP3);
        callback.onResponse(response(command, EP3, iter(data), true));

        assertThat(callback.condition.isSignalled()).isTrue();
        assertThat(callback.speculationLatencySampleNanos()).isBetween(0L, TimeUnit.MILLISECONDS.toNanos(PAUSE_MS) - 1);
    }

    @Test
    public void originalResponseAfterSpeculationCountsInFull()
    {
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = callback();
        callback.markRequestsSent();
        callback.onResponse(response(command, EP1, iter(data), false));

        // EP2 is slow, so the coordinator speculates to EP3, but EP2 still answers first
        Uninterruptibles.sleepUninterruptibly(PAUSE_MS, TimeUnit.MILLISECONDS);
        callback.markSpeculated(EP3);
        callback.onResponse(response(command, EP2, iter(data), true));
        assertThat(callback.condition.isSignalled()).isTrue();
        callback.onResponse(response(command, EP3, iter(data), true));

        // EP2's whole response time is a real replica latency, so it counts
        assertThat(callback.speculationLatencySampleNanos()).isGreaterThanOrEqualTo(TimeUnit.MILLISECONDS.toNanos(PAUSE_MS));
    }

    @Test
    public void lateResponseIsIgnored()
    {
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = callback();
        callback.markRequestsSent();
        callback.onResponse(response(command, EP1, iter(data), false));
        callback.onResponse(response(command, EP2, iter(data), true));
        assertThat(callback.condition.isSignalled()).isTrue();

        Uninterruptibles.sleepUninterruptibly(PAUSE_MS, TimeUnit.MILLISECONDS);
        callback.onResponse(response(command, EP3, iter(data), true));

        assertThat(callback.speculationLatencySampleNanos()).isBetween(0L, TimeUnit.MILLISECONDS.toNanos(PAUSE_MS) - 1);
    }

    @Test
    public void noSampleWhenRequestsNotMarkedSent()
    {
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = callback();
        callback.onResponse(response(command, EP1, iter(data), false));
        callback.onResponse(response(command, EP2, iter(data), true));

        assertThat(callback.speculationLatencySampleNanos()).isEqualTo(-1);
    }

    @Test
    public void noSampleWithoutResponses()
    {
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = callback();

        assertThat(callback.speculationLatencySampleNanos()).isEqualTo(-1);
    }

    private ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback()
    {
        EndpointsForToken replicas = EndpointsForToken.of(dk.getToken(), full(EP1), full(EP2), full(EP3));
        ReplicaPlan.SharedForTokenRead plan = ReplicaPlan.shared(new ReplicaPlan.ForTokenRead(ks, ks.getReplicationStrategy(), ConsistencyLevel.QUORUM, replicas, replicas, replicas, null, (self) -> null, Epoch.EMPTY));
        long now = System.nanoTime();
        Dispatcher.RequestTime requestTime = new Dispatcher.RequestTime(now, now);
        DigestResolver<EndpointsForToken, ReplicaPlan.ForTokenRead> resolver = new DigestResolver<>(ReadCoordinator.DEFAULT, command, plan, requestTime);
        return new ReadCallback<>(resolver, command, plan, requestTime);
    }
}
