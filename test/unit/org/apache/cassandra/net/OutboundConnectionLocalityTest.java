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
package org.apache.cassandra.net;

import java.util.Collections;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import org.awaitility.Awaitility;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLog;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.OutboundConnectionSettings.Framing;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.net.ConnectionType.SMALL_MESSAGES;
import static org.apache.cassandra.net.NoPayload.noPayload;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class OutboundConnectionLocalityTest
{
    private static final SocketFactory factory = new SocketFactory();

    @BeforeClass
    public static void startup()
    {
        DatabaseDescriptor.daemonInitialization();
        ClusterMetadataTestHelper.setInstanceForTest();
        ClusterMetadataTestHelper.register(FBUtilities.getBroadcastAddressAndPort(), "dc0", "rack0");
        CommitLog.instance.start();
        DatabaseDescriptor.setInternodeCompression(Config.InternodeCompression.dc);
        DatabaseDescriptor.getRawConfig().inter_dc_tcp_nodelay = false;
    }

    @AfterClass
    public static void cleanup() throws InterruptedException { factory.shutdownNow(); }

    @Test
    public void sameDcLearnedAfterCreation() throws Throwable { check("127.0.0.2", "dc0", s -> s, true, Framing.CRC); }

    @Test
    public void remoteDcLearnedAfterCreation() throws Throwable { check("127.0.0.3", "dc1", s -> s, false, Framing.LZ4); }

    @Test
    public void explicitSettingsKept() throws Throwable
    {
        check("127.0.0.4", "dc0", s -> s.withTcpNoDelay(false).withFraming(Framing.LZ4), false, Framing.LZ4);
    }

    @Test
    public void sameDcLearnedAfterMessagingServiceCreatedConnections() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.5");
        Verb._TEST_2.unsafeSetHandler(() -> msg -> {});
        InboundSockets inbound = new InboundSockets(Collections.singletonList(new InboundConnectionSettings().withBindAddress(peer).withSocketFactory(factory)));
        MessagingService.instance().send(Message.out(Verb._TEST_2, noPayload), peer);
        OutboundConnection small = MessagingService.instance().channelManagers.get(peer).small;
        assertEquals(Framing.LZ4, small.settings().framing);
        ClusterMetadataTestHelper.register(peer, "dc0", "rack0");
        inbound.open().sync();
        try
        {
            Awaitility.await().atMost(20, TimeUnit.SECONDS).until(() -> {
                MessagingService.instance().send(Message.out(Verb._TEST_2, noPayload), peer);
                return small.isConnected();
            });
            assertTrue(small.settings().tcpNoDelay);
            assertEquals(Framing.CRC, small.settings().framing);
        }
        finally
        {
            MessagingService.instance().channelManagers.get(peer).close(false).get(30, TimeUnit.SECONDS);
            inbound.close().get(30, TimeUnit.SECONDS);
        }
    }

    private void check(String ip, String dc, Function<OutboundConnectionSettings, OutboundConnectionSettings> f, boolean noDelay, Framing framing) throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName(ip);
        InboundConnectionSettings in = new InboundConnectionSettings().withBindAddress(peer).withSocketFactory(factory);
        InboundSockets inbound = new InboundSockets(Collections.singletonList(in));
        OutboundConnectionSettings raw = f.apply(new OutboundConnectionSettings(peer)).withDefaultReserveLimits().withSocketFactory(factory);
        OutboundConnection out = new OutboundConnection(SMALL_MESSAGES, raw,
            new ResourceLimits.EndpointAndGlobal(new ResourceLimits.Concurrent(1 << 24), raw.applicationSendQueueReserveGlobalCapacityInBytes));
        try
        {
            // unknown peer: treated as remote
            assertEquals(false, out.settings().tcpNoDelay);
            assertEquals(Framing.LZ4, out.settings().framing);
            ClusterMetadataTestHelper.register(peer, dc, "rack0");
            inbound.open().sync();
            for (int i = 0; i < 20; i++)
            {
                CountDownLatch done = new CountDownLatch(1);
                Verb._TEST_1.unsafeSetHandler(() -> msg -> done.countDown());
                out.enqueue(Message.out(Verb._TEST_1, noPayload));
                assertTrue(done.await(10, TimeUnit.SECONDS));
                assertEquals(noDelay, out.settings().tcpNoDelay);
                assertEquals(framing, out.settings().framing);
                assertEquals(peer, out.settings().to);
                assertEquals(i + 1, out.successfulConnections());
                assertTrue(out.interrupt());
                Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> !out.isConnected());
            }
            // reconnectWith must replace what later attempts resolve from
            out.reconnectWith(raw.withTcpNoDelay(!noDelay).withFraming(Framing.CRC)).get(10, TimeUnit.SECONDS);
            CountDownLatch done = new CountDownLatch(1);
            Verb._TEST_1.unsafeSetHandler(() -> msg -> done.countDown());
            out.enqueue(Message.out(Verb._TEST_1, noPayload));
            assertTrue(done.await(10, TimeUnit.SECONDS));
            assertEquals(!noDelay, out.settings().tcpNoDelay);
            assertEquals(Framing.CRC, out.settings().framing);
        }
        finally
        {
            out.close(false).get(30, TimeUnit.SECONDS);
            inbound.close().get(30, TimeUnit.SECONDS);
        }
    }
}
