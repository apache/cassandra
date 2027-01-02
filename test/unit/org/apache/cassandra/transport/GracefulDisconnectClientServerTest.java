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

import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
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
import org.apache.cassandra.transport.messages.ReadyMessage;
import org.apache.cassandra.transport.messages.RegisterMessage;
import org.apache.cassandra.transport.messages.StartupMessage;
import org.apache.cassandra.transport.messages.SupportedMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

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
        return connectSubscriber(ProtocolVersion.V5, cooperative);
    }

    /**
     * Opens a connection that subscribes to GRACEFUL_DISCONNECT. A cooperative client closes itself once its
     * in-flight requests are done; an uncooperative one never does, so the stop force-closes it at the end of the
     * grace period.
     */
    private SimpleClient connectSubscriber(ProtocolVersion version, boolean cooperative) throws Exception
    {
        SimpleClient.Builder builder = SimpleClient.builder(address.getHostAddress(), port)
                                                   .protocolVersion(version);
        if (!cooperative)
            builder.ignoreGracefulDisconnect();

        SimpleClient client = builder.build();
        client.connect(false);
        assertThat(client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT))))
        .isInstanceOf(ReadyMessage.class);
        return client;
    }

    private SimpleClient connectWithoutSubscribing() throws Exception
    {
        SimpleClient client = SimpleClient.builder(address.getHostAddress(), port)
                                          .protocolVersion(ProtocolVersion.V5)
                                          .build();
        client.connect(false);
        return client;
    }

    private static List<Event.Type> recordEvents(SimpleClient client)
    {
        List<Event.Type> events = new CopyOnWriteArrayList<>();
        client.setEventHandler(event -> events.add(event.type));
        return events;
    }

    private int subscriberCount()
    {
        return server.getChannelsSubscribedToGracefulDisconnect().size();
    }

    /**
     * @param beforeStartup whether to send OPTIONS before STARTUP, which {@link InitialConnectionHandler} answers,
     *                      rather than after it, which {@link OptionsMessage#execute} answers
     * @return whether the SUPPORTED response advertises GRACEFUL_DISCONNECT
     */
    private boolean advertisesGracefulDisconnect(boolean beforeStartup) throws Exception
    {
        try (SimpleClient client = SimpleClient.builder(address.getHostAddress(), port)
                                               .protocolVersion(ProtocolVersion.V5)
                                               .build())
        {
            if (beforeStartup)
                client.establishConnection();
            else
                client.connect(false);
            SupportedMessage supported = (SupportedMessage) client.execute(new OptionsMessage());
            return supported.supported.containsKey(StartupMessage.GRACEFUL_DISCONNECT);
        }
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
    public void testAdvertisedAndSubscribableWhenEnabled() throws Exception
    {
        assertThat(advertisesGracefulDisconnect(true)).as("advertised in reply to OPTIONS before STARTUP").isTrue();
        assertThat(advertisesGracefulDisconnect(false)).as("advertised in reply to OPTIONS after STARTUP").isTrue();

        try (SimpleClient notSubscribed = connectWithoutSubscribing())
        {
            assertThat(subscriberCount()).as("a connection is not subscribed until it sends REGISTER").isEqualTo(0);

            try (SimpleClient v4 = connectSubscriber(ProtocolVersion.V4, true);
                 SimpleClient v5 = connectSubscriber(ProtocolVersion.V5, true))
            {
                assertThat(subscriberCount()).as("both a V4 and a V5 connection can subscribe").isEqualTo(2);
            }
        }
    }

    @Test
    public void testNotAdvertisedAndRegisterIgnoredWhenDisabled() throws Exception
    {
        DatabaseDescriptor.getRawConfig().graceful_disconnect_enabled = false;
        try
        {
            assertThat(advertisesGracefulDisconnect(true)).as("not advertised in reply to OPTIONS before STARTUP").isFalse();
            assertThat(advertisesGracefulDisconnect(false)).as("not advertised in reply to OPTIONS after STARTUP").isFalse();

            try (SimpleClient client = connectSubscriber(true))
            {
                assertThat(subscriberCount()).as("REGISTER for GRACEFUL_DISCONNECT is accepted but ignored").isEqualTo(0);
            }
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().graceful_disconnect_enabled = true;
        }
    }

    @Test
    public void testEventDeliveredOnlyToSubscribersOnV4AndV5() throws Exception
    {
        long baselineForced = ClientMetrics.instance.getForcedDisconnectsCount();
        try (SimpleClient v4 = connectSubscriber(ProtocolVersion.V4, true);
             SimpleClient v5 = connectSubscriber(ProtocolVersion.V5, true);
             SimpleClient notSubscribed = connectWithoutSubscribing())
        {
            List<Event.Type> v4Events = recordEvents(v4);
            List<Event.Type> v5Events = recordEvents(v5);
            List<Event.Type> notSubscribedEvents = recordEvents(notSubscribed);

            // Returns once both subscribers have closed their connections in response to the event.
            server.stop();

            assertThat(v4Events).as("the V4 subscriber receives the event once").containsExactly(Event.Type.GRACEFUL_DISCONNECT);
            assertThat(v5Events).as("the V5 subscriber receives the event once").containsExactly(Event.Type.GRACEFUL_DISCONNECT);
            assertThat(v4.isDraining()).isTrue();
            assertThat(v5.isDraining()).isTrue();
            assertThat(notSubscribedEvents).as("a connection that did not subscribe receives no event").isEmpty();
            assertThat(notSubscribed.isDraining()).isFalse();
            assertThat(ClientMetrics.instance.getForcedDisconnectsCount())
            .as("both subscribers closed their connections themselves")
            .isEqualTo(baselineForced);
        }
    }

    @Test
    public void testNewConnectionsRefusedDuringGracePeriod() throws Exception
    {
        int baselineDraining = ClientMetrics.instance.getConnectionsDraining();
        try (Socket beforeStop = new Socket(address, port))
        {
            assertThat(beforeStop.isConnected()).as("the acceptor takes connections before the stop").isTrue();
        }

        try (SimpleClient client = connectSubscriber(false))
        {
            CompletableFuture<Void> stop = CompletableFuture.runAsync(server::stop);
            awaitConnectionsDraining(baselineDraining + 1);

            assertThatThrownBy(() -> new Socket(address, port).close())
            .as("no new connection is accepted during the grace period")
            .isInstanceOf(ConnectException.class);
            assertThat(isServed(client)).as("the subscribed connection is still served").isTrue();

            stop.get(10, TimeUnit.SECONDS);
        }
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
