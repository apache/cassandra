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

package org.apache.cassandra.transport;

import java.net.InetAddress;
import java.net.ServerSocket;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.auth.AllowAllAuthenticator;
import org.apache.cassandra.auth.AllowAllAuthorizer;
import org.apache.cassandra.auth.AllowAllNetworkAuthorizer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.transport.messages.OptionsMessage;
import org.apache.cassandra.transport.messages.RegisterMessage;
import org.apache.cassandra.transport.messages.SupportedMessage;

import static org.assertj.core.api.Assertions.assertThat;

public class GracefulDisconnectClientServerTest
{
    private static final long GRACE_PERIOD_MILLIS = 2000;

    private InetAddress address;
    private int port;
    private Server server;

    @Before
    public void setup() throws Exception
    {
        DatabaseDescriptor.toolInitialization();
        DatabaseDescriptor.setAuthenticator(new AllowAllAuthenticator());
        DatabaseDescriptor.setAuthorizer(new AllowAllAuthorizer());
        DatabaseDescriptor.setNetworkAuthorizer(new AllowAllNetworkAuthorizer());

        // graceful_disconnect_enabled has no dedicated setter (yaml-only by design); poke the raw config.
        DatabaseDescriptor.getRawConfig().graceful_disconnect_enabled = true;
        DatabaseDescriptor.setGracefulDisconnectGracePeriod(GRACE_PERIOD_MILLIS);

        address = InetAddress.getLoopbackAddress();
        try (ServerSocket serverSocket = new ServerSocket(0))
        {
            port = serverSocket.getLocalPort();
        }

        server = new Server.Builder().withHost(address).withPort(port).build();
        server.start();
        // No-op if some earlier test in this JVM already initialized the (process-wide) singleton.
        ClientMetrics.instance.init(server);
    }

    @After
    public void teardown()
    {
        if (server != null)
            server.stop(true);
    }

    private SimpleClient connectSubscriber(boolean cooperative) throws Exception
    {
        SimpleClient.Builder builder = SimpleClient.builder(address.getHostAddress(), port)
                                                   .protocolVersion(ProtocolVersion.V5);
        if (!cooperative)
            builder.ignoreGracefulDisconnect();

        SimpleClient client = builder.build();
        client.connect(false);
        client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
        return client;
    }

    private static boolean isServed(SimpleClient client)
    {
        try
        {
            return client.execute(new OptionsMessage()) instanceof SupportedMessage;
        }
        catch (Throwable t)
        {
            return false;
        }
    }

    private boolean canConnectAndBeServed()
    {
        try (SimpleClient client = SimpleClient.builder(address.getHostAddress(), port)
                                               .protocolVersion(ProtocolVersion.V5)
                                               .build())
        {
            client.connect(false);
            return isServed(client);
        }
        catch (Throwable t)
        {
            return false;
        }
    }

    private static void awaitConnectionsDraining(int expected)
    {
        Awaitility.await()
                  .atMost(10, TimeUnit.SECONDS)
                  .until(() -> ClientMetrics.instance.getConnectionsDraining() == expected);
    }

    @Test
    public void testCooperativeClientDrainsAndMetricsReturnToBaseline() throws Exception
    {
        long baselineForced = ClientMetrics.instance.getForcedDisconnectsCount();
        int baselineDraining = ClientMetrics.instance.getConnectionsDraining();

        try (SimpleClient client = connectSubscriber(true))
        {
            // Cooperative client closes its own channel as soon as it sees the event, so the drain
            // should complete well within the grace period, with nothing force-disconnected.
            server.stop();

            // The gauge is decremented by close listeners on the channel's event loop, so wait for it to settle.
            Awaitility.await()
                      .atMost(5, TimeUnit.SECONDS)
                      .untilAsserted(() -> {
                          assertThat(ClientMetrics.instance.getConnectionsDraining())
                          .as("connectionsDraining should settle back to its pre-drain baseline")
                          .isEqualTo(baselineDraining);
                          assertThat(ClientMetrics.instance.getForcedDisconnectsCount())
                          .as("a cooperative disconnect must not be counted as forced")
                          .isEqualTo(baselineForced);
                      });
        }
    }

    @Test
    public void testUncooperativeClientIsCountedDrainingThenForceDisconnected() throws Exception
    {
        long baselineForced = ClientMetrics.instance.getForcedDisconnectsCount();
        int baselineDraining = ClientMetrics.instance.getConnectionsDraining();

        try (SimpleClient client = connectSubscriber(false))
        {
            CompletableFuture<Void> stop = CompletableFuture.runAsync(server::stop);

            // While the grace period is still running, the uncooperative client's channel is still open,
            // so it must be reflected as draining.
            awaitConnectionsDraining(baselineDraining + 1);

            stop.get(10, TimeUnit.SECONDS);

            // The force-close is not awaited by the drain, so the gauge's decrement can land after stop() returns.
            Awaitility.await()
                      .atMost(5, TimeUnit.SECONDS)
                      .untilAsserted(() -> {
                          assertThat(ClientMetrics.instance.getConnectionsDraining())
                          .as("connectionsDraining should settle back to baseline once the channel is force-closed")
                          .isEqualTo(baselineDraining);
                          assertThat(ClientMetrics.instance.getForcedDisconnectsCount())
                          .as("the uncooperative client should be counted as a forced disconnect")
                          .isEqualTo(baselineForced + 1);
                      });
        }
    }

    @Test
    public void testStartDuringGracePeriod() throws Exception
    {
        int baselineDraining = ClientMetrics.instance.getConnectionsDraining();
        try (SimpleClient client = connectSubscriber(false))
        {
            CompletableFuture<Void> stop = CompletableFuture.runAsync(server::stop);
            awaitConnectionsDraining(baselineDraining + 1);

            CompletableFuture<Void> start = CompletableFuture.runAsync(server::start);
            Uninterruptibles.sleepUninterruptibly(500, TimeUnit.MILLISECONDS);
            // Server.start() won't run until Server.stop() finishes
            assertThat(start).as("the start waits for the stop in progress").isNotDone();
            assertThat(server.isRunning()).as("not running while the stop is in its grace period").isFalse();
            assertThat(isServed(client))
            .as("the subscribed client is still served while the start waits")
            .isTrue();

            stop.get(10, TimeUnit.SECONDS);
            start.get(10, TimeUnit.SECONDS);
            Awaitility.await()
                      .atMost(5, TimeUnit.SECONDS)
                      .until(() -> !client.isConnected());
        }

        assertThat(server.isRunning()).as("running after the start").isTrue();
        assertThat(canConnectAndBeServed()).as("serving after the start").isTrue();
        assertThat(server.getChannelsSubscribedToGracefulDisconnect().size())
        .as("no subscriptions carried over from before the restart")
        .isEqualTo(0);
    }

    @Test
    public void testStopTwiceDuringGracePeriod() throws Exception
    {
        int baselineDraining = ClientMetrics.instance.getConnectionsDraining();
        long baselineForced = ClientMetrics.instance.getForcedDisconnectsCount();
        try (SimpleClient client = connectSubscriber(false))
        {
            CompletableFuture<Void> firstStop = CompletableFuture.runAsync(server::stop);
            awaitConnectionsDraining(baselineDraining + 1);

            // second Server.stop() should wait for the first to finish
            CompletableFuture<Void> secondStop = CompletableFuture.runAsync(server::stop);
            Uninterruptibles.sleepUninterruptibly(500, TimeUnit.MILLISECONDS);
            assertThat(secondStop).as("the second stop waits for the first").isNotDone();
            assertThat(isServed(client))
            .as("a second stop does not cut the grace period short")
            .isTrue();

            firstStop.get(10, TimeUnit.SECONDS);
            secondStop.get(10, TimeUnit.SECONDS);
            Awaitility.await()
                      .atMost(5, TimeUnit.SECONDS)
                      .until(() -> !client.isConnected());
        }

        assertThat(server.isRunning()).isFalse();
        assertThat(canConnectAndBeServed()).isFalse();
        awaitConnectionsDraining(baselineDraining);
        assertThat(ClientMetrics.instance.getForcedDisconnectsCount())
        .as("the client is force-closed once, by the first stop")
        .isEqualTo(baselineForced + 1);

        // After two Server.stop(), Server.start() should run fine
        server.start();
        assertThat(server.isRunning()).isTrue();
        assertThat(canConnectAndBeServed()).isTrue();
    }
}
