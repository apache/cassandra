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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.CassandraDaemon;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Event;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.OptionsMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ReadyMessage;
import org.apache.cassandra.transport.messages.RegisterMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.transport.messages.StartupMessage;
import org.apache.cassandra.transport.messages.SupportedMessage;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class GracefulDisconnectTest
{

    @BeforeClass
    public static void setUp() throws IOException
    {
        DatabaseDescriptor.daemonInitialization();
    }

    public Cluster buildCluster(int nodeCount, boolean gracefulDisconnectEnabled) throws IOException
    {
        return Cluster
               .build(nodeCount)
               .withConfig(config ->
                           config
                           .with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP)
                           .set("graceful_disconnect_enabled", gracefulDisconnectEnabled))
               .start();
    }

    @Test
    public void testGracefulDisconnectAdvertisedWhenEnabled() throws IOException
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042).build())
            {
                client.connect(false);
                Message.Response response = client.execute(new OptionsMessage());
                SupportedMessage supported = (SupportedMessage) response;

                assertThat(supported.supported.containsKey(StartupMessage.GRACEFUL_DISCONNECT))
                .as("GRACEFUL_DISCONNECT should be advertised in SUPPORTED when enabled")
                .isTrue();
            }
        }
    }

    @Test
    public void testGracefulDisconnectDoesNotAdvertisedWhenNotEnabled() throws IOException
    {
        try (Cluster cluster = buildCluster(1, false))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042).build())
            {
                client.connect(false);
                SupportedMessage supported = (SupportedMessage) client.execute(new OptionsMessage());

                assertThat(supported.supported.containsKey(StartupMessage.GRACEFUL_DISCONNECT))
                .as("GRACEFUL_DISCONNECT should NOT be advertised in SUPPORTED when disabled")
                .isFalse();
            }
        }
    }

    @Test
    public void testSubscriptionViaREGISTER() throws IOException
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .build())
            {
                client.connect(false);
                Message.Response response = client.execute(
                new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                assertThat(response).isInstanceOf(ReadyMessage.class);

                int subscribedCount = cluster.get(1).callOnInstance(() ->
                                                                    CassandraDaemon.getInstanceForTesting()
                                                                                   .nativeTransportService()
                                                                                   .getChannelsSubscribedToGracefulDisconnect()
                                                                                   .size());

                assertThat(subscribedCount)
                .as("One channel should be subscribed to GRACEFUL_DISCONNECT")
                .isEqualTo(1);
            }
        }
    }

    @Test
    public void testSubscriptionViaREGISTEROnV4() throws IOException
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042).protocolVersion(ProtocolVersion.V4).build())
            {
                client.connect(false);

                Message.Response response = client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
                assertThat(response).isInstanceOf(ReadyMessage.class);

                int subscribedCount = cluster.get(1).callOnInstance(() ->
                                                                    CassandraDaemon.getInstanceForTesting()
                                                                                   .nativeTransportService()
                                                                                   .getChannelsSubscribedToGracefulDisconnect()
                                                                                   .size());

                assertThat(subscribedCount)
                .as("Graceful disconnect is supported from protocol v4, so a V4 client should be able to subscribe")
                .isEqualTo(1);
            }
        }
    }

    @Test
    public void testNonSubscribedClientDoesNotReceiveEvent() throws IOException
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V4)
                                                   .build())
            {
                client.connect(false);
                int subscribedCount = cluster.get(1).callOnInstance(() ->
                                                                    CassandraDaemon.getInstanceForTesting()
                                                                                   .nativeTransportService()
                                                                                   .getChannelsSubscribedToGracefulDisconnect()
                                                                                   .size());
                assertThat(subscribedCount).isEqualTo(0);
            }
        }
    }

    @Test
    public void testServerStopsAcceptingNewConnectionsOnDrain() throws IOException
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042).build())
            {
                client.connect(false);
                cluster.get(1).nodetool("drain");

                assertThatThrownBy(() -> {
                    SimpleClient newClient = SimpleClient.builder(nativeAddr.getHostString(), 9042).build();
                    newClient.connect(false);
                }).as("Server should reject new connections after stopAcceptingNewConnections")
                  .isNotNull();
                cluster.get(1).shutdown();
            }
        }
    }

    @Test
    public void testNoEventEmittedWhenDisabled() throws IOException
    {
        try (Cluster cluster = buildCluster(1, false))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042).build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                int subscribedCount = cluster.get(1).callOnInstance(() ->
                                                                    CassandraDaemon.getInstanceForTesting()
                                                                                   .nativeTransportService()
                                                                                   .getChannelsSubscribedToGracefulDisconnect()
                                                                                   .size());

                assertThat(subscribedCount).isEqualTo(0);

                boolean disabled = cluster.get(1).callOnInstance(() -> !DatabaseDescriptor.getGracefulDisconnectEnabled());
                assertThat(disabled).isTrue();
            }
        }
    }

    @Test
    public void testDrainProceedsImmediatelyWithNoSubscribedConnections() throws IOException
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V4)
                                                   .build())
            {
                client.connect(false);
                cluster.get(1).nodetoolResult("drain").asserts().success();
                cluster.get(1).shutdown();
            }
        }
    }

    @Test
    public void testMultipleConnectionsCanSubscribe() throws IOException
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client1 = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                    .protocolVersion(ProtocolVersion.V5)
                                                    .build();
                 SimpleClient client2 = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                    .protocolVersion(ProtocolVersion.V5)
                                                    .build())
            {
                client1.connect(false);
                client2.connect(false);

                client1.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
                client2.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                int subscribedCount = cluster.get(1).callOnInstance(() ->
                                                                    CassandraDaemon.getInstanceForTesting()
                                                                                   .nativeTransportService()
                                                                                   .getChannelsSubscribedToGracefulDisconnect()
                                                                                   .size());

                assertThat(subscribedCount).isEqualTo(2);
            }
        }
    }

    @Test
    public void testInFlightQueryCompletesDuringDrain() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(2, true))
        {
            // Hold node 1's replica read to node 2 (sent from the native request thread) until node 1 has
            // started draining, so the query is guaranteed to be in flight when GRACEFUL_DISCONNECT is sent.
            CountDownLatch requestInFlight = new CountDownLatch(1);
            CountDownLatch releaseRequest = new CountDownLatch(1);
            cluster.filters().outbound().verbs(Verb.READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                requestInFlight.countDown();
                Uninterruptibles.awaitUninterruptibly(releaseRequest, 30, TimeUnit.SECONDS);
                return false;
            }).drop();

            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                CompletableFuture<Message.Response> query = CompletableFuture.supplyAsync(() ->
                    client.execute(new QueryMessage("SELECT val FROM ks.tbl WHERE id = 1",
                                                    QueryOptions.forInternalCalls(ConsistencyLevel.ALL, Collections.emptyList()))));
                assertThat(requestInFlight.await(30, TimeUnit.SECONDS))
                .as("the query should reach the coordinator before drain starts")
                .isTrue();

                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("drain").asserts().success());

                // The client has been told to drain while its query is still being processed by the server.
                Awaitility.await()
                          .atMost(30, TimeUnit.SECONDS)
                          .until(client::isDraining);
                assertThat(query.isDone()).isFalse();

                releaseRequest.countDown();

                assertThat(query.get(30, TimeUnit.SECONDS))
                .as("an in-flight query must complete during drain without connection drop or timeout")
                .isInstanceOf(ResultMessage.Rows.class);

                drainFuture.get(30, TimeUnit.SECONDS);

                assertThat(client.isConnected())
                .as("the client closes its connection once its in-flight query has completed")
                .isFalse();

                long forcedCount = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.forcedDisconnects.getCount());
                assertThat(forcedCount)
                .as("a client that closed after its in-flight query completed must not be force-disconnected")
                .isEqualTo(0);
            }
        }
    }

    @Test
    public void testCooperativeClientDisconnectsWithinGracePeriod() throws Exception
    {
        try (Cluster cluster = buildCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();

            SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                              .protocolVersion(ProtocolVersion.V5)
                                              .build();
            client.connect(false);
            client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

            cluster.get(1).nodetool("drain");

            long forcedCount = cluster.get(1).callOnInstance(() ->
                ClientMetrics.instance.forcedDisconnects.getCount()
            );
            assertThat(forcedCount).as("ForcedDisconnects metric should be 0 for a cooperative client").isEqualTo(0);
        }
    }

    // Grace period for the multi-node tests below.
    private static final String GRACE_PERIOD = "4s";

    private Cluster buildMultiNodeCluster(int nodeCount, boolean gracefulDisconnectEnabled) throws IOException
    {
        Cluster cluster = Cluster.build(nodeCount)
                                  .withConfig(config ->
                                              config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP, Feature.NETWORK)
                                                    .set("graceful_disconnect_enabled", gracefulDisconnectEnabled)
                                                    .set("graceful_disconnect_grace_period", GRACE_PERIOD))
                                  .start();
        cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + nodeCount + '}');
        cluster.schemaChange("CREATE TABLE ks.tbl (id int PRIMARY KEY, val text)");
        // Write the row to every node's local storage, since the tests below read it from nodes other
        // than the one being drained.
        for (int i = 1; i <= nodeCount; i++)
            cluster.get(i).executeInternal("INSERT INTO ks.tbl (id, val) VALUES (1, 'test_val')");
        return cluster;
    }

    private static String selectVal(SimpleClient client)
    {
        Message.Response response = client.execute(new QueryMessage(
        "SELECT val FROM ks.tbl WHERE id = 1",
        QueryOptions.DEFAULT));
        ResultMessage.Rows rows = (ResultMessage.Rows) response;
        return new String(rows.result.rows.get(0).get(0), StandardCharsets.UTF_8);
    }

    @Test
    public void testGracefulDisconnectAllowsInFlightAndOtherNodesToProceed() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(3, true))
        {
            InetSocketAddress drainingAddr = cluster.get(1).config().broadcastAddress();
            InetSocketAddress otherAddr = cluster.get(2).config().broadcastAddress();

            // Registered, but deliberately does not close itself on receiving the event - so the only
            // thing keeping its connection alive (and serving requests) is the server's grace period,
            // not client cooperation. Contrast with testWithoutGracefulDisconnectQueryFails, which probes
            // the same scenario with the feature off.
            try (SimpleClient drainingClient = SimpleClient.builder(drainingAddr.getHostString(), 9042)
                                                            .protocolVersion(ProtocolVersion.V5)
                                                            .ignoreGracefulDisconnect()
                                                            .build();
                 SimpleClient otherClient = SimpleClient.builder(otherAddr.getHostString(), 9042)
                                                        .protocolVersion(ProtocolVersion.V5)
                                                        .build())
            {
                drainingClient.connect(false);
                drainingClient.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
                otherClient.connect(false);

                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("drain").asserts().success()
                );

                // Wait for native transport shutdown to actually begin, rather than guessing how long
                // drain's earlier steps (batchlog/snapshot/hints shutdown) take on this machine - that
                // preamble has no fixed bound and is exactly what makes a flat sleep flaky under CI load.
                // isRunning() flips to false the instant Server.stop() is entered, before any graceful-
                // disconnect-specific branching, so this fires identically whether the feature is on or
                // off - it only tells us the preamble is done, not which path we're on.
                Awaitility.await()
                          .atMost(15, TimeUnit.SECONDS)
                          .until(() -> !cluster.get(1).callOnInstance(() ->
                              CassandraDaemon.getInstanceForTesting().nativeTransportService().isRunning()));

                // Wait until GRACEFUL_DISCONNECT has been sent, i.e. the grace period is running.
                Awaitility.await()
                          .atMost(15, TimeUnit.SECONDS)
                          .until(() -> cluster.get(1).callOnInstance(() -> ClientMetrics.instance.connectionsDraining.get()) == 1);

                // With native transport shutdown confirmed underway, a request made now is not merely
                // rejected cleanly - it is processed normally, because the grace period is still running.
                // That is the actual value graceful disconnect buys you. If this were run with the feature
                // disabled (see testWithoutGracefulDisconnectQueryFails, or flip the flag
                // above to false), the connection would already be gone by now and this call would fail
                // with a timeout instead of returning a value.
                assertThat(selectVal(drainingClient))
                .as("a request made mid-drain is processed normally, not rejected")
                .isEqualTo("test_val");

                assertThat(selectVal(otherClient)).isEqualTo("test_val");

                drainFuture.get(30, TimeUnit.SECONDS);

                // Once the full grace period elapses, a connection that never cooperated is force-closed -
                // but only after remaining usable for the whole window probed above.
                assertThat(drainingClient.isConnected())
                .as("the connection is force-closed once the grace period runs out")
                .isFalse();

                // Other nodes keep working after the drain completes too.
                assertThat(selectVal(otherClient)).isEqualTo("test_val");
            }
        }
    }

    @Test
    public void testWithoutGracefulDisconnectQueryFails() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(3, false))
        {
            InetSocketAddress drainingAddr = cluster.get(1).config().broadcastAddress();
            InetSocketAddress otherAddr = cluster.get(2).config().broadcastAddress();

            // Same scenario as testGracefulDisconnectAllowsInFlightAndOtherNodesToProceed, with the feature off.
            try (SimpleClient drainingClient = SimpleClient.builder(drainingAddr.getHostString(), 9042)
                                                           .protocolVersion(ProtocolVersion.V5)
                                                           .ignoreGracefulDisconnect()
                                                           .build();
                 SimpleClient otherClient = SimpleClient.builder(otherAddr.getHostString(), 9042)
                                                        .protocolVersion(ProtocolVersion.V5)
                                                        .build())
            {
                drainingClient.connect(false);
                otherClient.connect(false);

                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                                                                                 cluster.get(1).nodetoolResult("drain").asserts().success()
                );

                // Wait for native transport shutdown to actually begin, rather than guessing how long
                // drain's earlier steps (batchlog/snapshot/hints shutdown) take on this machine - that
                // preamble has no fixed bound and is exactly what makes a flat sleep flaky under CI load.
                // isRunning() flips to false the instant Server.stop() is entered, before any graceful-
                // disconnect-specific branching, so this fires identically whether the feature is on or
                // off - it only tells us the preamble is done, not which path we're on.
                Awaitility.await()
                          .atMost(15, TimeUnit.SECONDS)
                          .until(() -> !cluster.get(1).callOnInstance(() ->
                                                                      CassandraDaemon.getInstanceForTesting().nativeTransportService().isRunning()));

                // Without graceful disconnect the server closes the connection without warning.
                Awaitility.await()
                          .atMost(15, TimeUnit.SECONDS)
                          .until(() -> !drainingClient.isConnected());
                assertThat(drainingClient.isDraining())
                .as("the client was never warned before its connection was closed")
                .isFalse();

                assertThatThrownBy(() -> selectVal(drainingClient))
                .as("without graceful disconnect, query should timeout")
                .hasMessage("timeout");

                assertThat(selectVal(otherClient)).isEqualTo("test_val");

                drainFuture.get(30, TimeUnit.SECONDS);

                // Other nodes keep working after the drain completes too.
                assertThat(selectVal(otherClient)).isEqualTo("test_val");
            }
        }
    }

    @Test
    public void testUncooperativeClientIsCountedDrainingThenForceDisconnected() throws Exception
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config ->
                                                  config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP)
                                                        .set("graceful_disconnect_enabled", true)
                                                        .set("graceful_disconnect_grace_period", "2s"))
                                      .start())
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();

            long baselineForced = cluster.get(1).callOnInstance(() ->
                ClientMetrics.instance.forcedDisconnects.getCount()
            );

            // A client that registers for GRACEFUL_DISCONNECT but ignores it instead of closing its own
            // channel, simulating a driver that never implemented the cooperative-close contract.
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .ignoreGracefulDisconnect()
                                                   .build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() -> {
                    cluster.get(1).nodetool("drain");
                });

                // While the grace period is running, the still-open connection must be reflected as draining.
                Awaitility.await()
                          .atMost(2, TimeUnit.SECONDS)
                          .until(() -> cluster.get(1).callOnInstance(() ->
                              ClientMetrics.instance.connectionsDraining.get()) == 1);

                drainFuture.get(10, TimeUnit.SECONDS);

                int draining = cluster.get(1).callOnInstance(() ->
                    ClientMetrics.instance.connectionsDraining.get()
                );
                assertThat(draining).as("connectionsDraining should settle back to 0 once force-closed").isEqualTo(0);

                long forcedCount = cluster.get(1).callOnInstance(() ->
                    ClientMetrics.instance.forcedDisconnects.getCount()
                );
                assertThat(forcedCount)
                .as("ForcedDisconnects metric should count the uncooperative client")
                .isEqualTo(baselineForced + 1);
            }
        }
    }

    @Test
    public void testGracePeriodChangedAtRuntimeAppliesToExistingConnections() throws Exception
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config ->
                                                  config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP)
                                                        .set("graceful_disconnect_enabled", true)
                                                        .set("graceful_disconnect_grace_period", "60s"))
                                      .start())
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();

            long baselineForced = cluster.get(1).callOnInstance(() ->
                ClientMetrics.instance.forcedDisconnects.getCount()
            );

            // Client does not close the connection but wait
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .ignoreGracefulDisconnect()
                                                   .build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                // Change the grace period from 60s to 20s through the JMX implementation after the connection is established
                cluster.get(1).runOnInstance(() -> StorageService.instance.setGracefulDisconnectGracePeriod(2000));
                long gracePeriod = cluster.get(1).callOnInstance(() -> StorageService.instance.getGracefulDisconnectGracePeriod());
                assertThat(gracePeriod).isEqualTo(2000);

                long start = System.nanoTime();
                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("drain").asserts().success());

                drainFuture.get(20, TimeUnit.SECONDS);
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

                assertThat(elapsedMillis)
                .as("drain should wait for the new grace period before force-closing the uncooperative client")
                .isGreaterThanOrEqualTo(2000);

                Awaitility.await()
                          .atMost(5, TimeUnit.SECONDS)
                          .until(() -> !client.isConnected());

                long forcedCount = cluster.get(1).callOnInstance(() ->
                    ClientMetrics.instance.forcedDisconnects.getCount()
                );
                assertThat(forcedCount)
                .as("ForcedDisconnects metric should count the uncooperative client")
                .isEqualTo(baselineForced + 1);
            }
        }
    }
}