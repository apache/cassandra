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
import java.util.concurrent.Callable;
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
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.CassandraDaemon;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeState;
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

    // Grace period used by buildMultiNodeCluster unless a test passes its own.
    private static final String GRACE_PERIOD = "4s";

    private Cluster buildMultiNodeCluster(int nodeCount, boolean gracefulDisconnectEnabled) throws IOException
    {
        return buildMultiNodeCluster(nodeCount, gracefulDisconnectEnabled, GRACE_PERIOD);
    }

    private Cluster buildMultiNodeCluster(int nodeCount, boolean gracefulDisconnectEnabled, String gracePeriod) throws IOException
    {
        Cluster cluster = Cluster.build(nodeCount)
                                  .withConfig(config ->
                                              config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP, Feature.NETWORK)
                                                    .set("graceful_disconnect_enabled", gracefulDisconnectEnabled)
                                                    .set("graceful_disconnect_grace_period", gracePeriod))
                                  .start();
        cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + nodeCount + '}');
        cluster.schemaChange("CREATE TABLE ks.tbl (id int PRIMARY KEY, val text)");
        // Write the row to every node's local storage, since some tests read it from nodes other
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

    private static void assertStatusBinary(IInvokableInstance instance, boolean running)
    {
        assertThat(instance.nodetoolResult("statusbinary").getStdout().trim())
        .as("nodetool statusbinary")
        .isEqualTo(running ? "running" : "not running");
    }

    private static boolean isNativeTransportRunning(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> CassandraDaemon.getInstanceForTesting().nativeTransportService().isRunning());
    }

    /**
     * @return whether a new client can connect to node 1 and run a query, i.e. whether the native transport is
     * really serving, independently of what the server's state says
     */
    private static boolean canConnectAndQuery(Cluster cluster)
    {
        InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
        try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                               .protocolVersion(ProtocolVersion.V5)
                                               .build())
        {
            client.connect(false);
            return "test_val".equals(selectVal(client));
        }
        catch (Throwable t)
        {
            return false;
        }
    }

    /**
     * Opens a V5 connection to node 1 that subscribes to GRACEFUL_DISCONNECT but never closes itself in response,
     * so that a graceful stop keeps it open for the whole grace period.
     */
    private static SimpleClient connectUncooperativeSubscriber(Cluster cluster) throws IOException
    {
        InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
        SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                          .protocolVersion(ProtocolVersion.V5)
                                          .ignoreGracefulDisconnect()
                                          .build();
        client.connect(false);
        client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
        return client;
    }

    /**
     * Starts {@code nodetool <args>} on node 1 in the background, asserting that it succeeds.
     */
    private static CompletableFuture<Void> nodetoolAsync(Cluster cluster, String... args)
    {
        return CompletableFuture.runAsync(() -> cluster.get(1).nodetoolResult(args).asserts().success());
    }

    private static void awaitConnectionsDraining(Cluster cluster, int expected)
    {
        Awaitility.await()
                  .atMost(15, TimeUnit.SECONDS)
                  .until(() -> cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()) == expected);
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
                                                                                   .getChannelsSubscribedToGracefulDisconnectCount());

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
                                                                                   .getChannelsSubscribedToGracefulDisconnectCount());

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
                                                                                   .getChannelsSubscribedToGracefulDisconnectCount());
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
                assertStatusBinary(cluster.get(1), true);
                cluster.get(1).nodetool("drain");
                assertStatusBinary(cluster.get(1), false);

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
                                                                                   .getChannelsSubscribedToGracefulDisconnectCount());

                assertThat(subscribedCount).isEqualTo(0);

                boolean disabled = cluster.get(1).callOnInstance(() -> !DatabaseDescriptor.getGracefulDisconnectEnabled());
                assertThat(disabled).isTrue();
            }
        }
    }

    @Test
    public void testDrainProceedsImmediatelyWithNoSubscribedConnections() throws IOException
    {
        // set the grace period to 60s, so that if the drain waits for the graceful disconnect,
        // this test would fail
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config ->
                                                  config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP)
                                                        .set("graceful_disconnect_enabled", true)
                                                        .set("graceful_disconnect_grace_period", "60s"))
                                      .start())
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V4)
                                                   .build())
            {
                client.connect(false);
                assertStatusBinary(cluster.get(1), true);

                long start = System.nanoTime();
                cluster.get(1).nodetoolResult("drain").asserts().success();
                assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
                .as("with no subscribed connections the drain does not wait for the 60s grace period")
                .isLessThan(30_000);

                assertStatusBinary(cluster.get(1), false);
                long forced = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount());
                assertThat(forced).as("nothing was force-closed").isEqualTo(0);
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
                                                                                   .getChannelsSubscribedToGracefulDisconnectCount());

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
            }).drop(); // no request is actually dropped, it's only held until releaseRequest is counted down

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

                assertStatusBinary(cluster.get(1), true);
                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("drain").asserts().success());

                // The client has been told to drain while its query is still being processed by the server.
                Awaitility.await()
                          .atMost(30, TimeUnit.SECONDS)
                          .until(client::isDraining);
                assertThat(query.isDone()).isFalse();
                assertStatusBinary(cluster.get(1), false);

                releaseRequest.countDown();

                assertThat(query.get(30, TimeUnit.SECONDS))
                .as("an in-flight query must complete during drain without connection drop or timeout")
                .isInstanceOf(ResultMessage.Rows.class);

                drainFuture.get(30, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(1), false);

                assertThat(client.isConnected())
                .as("the client closes its connection once its in-flight query has completed")
                .isFalse();

                long forcedCount = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount());
                assertThat(forcedCount)
                .as("a client that closed after its in-flight query completed must not be force-disconnected")
                .isEqualTo(0);
            }
        }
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
                assertStatusBinary(cluster.get(1), true);
                assertStatusBinary(cluster.get(2), true);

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
                          .until(() -> cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()) == 1);
                assertStatusBinary(cluster.get(1), false);
                assertStatusBinary(cluster.get(2), true);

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
                assertStatusBinary(cluster.get(1), false);
                assertStatusBinary(cluster.get(2), true);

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

                assertStatusBinary(cluster.get(1), true);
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
                assertStatusBinary(cluster.get(1), false);
                assertStatusBinary(cluster.get(2), true);

                // Other nodes keep working after the drain completes too.
                assertThat(selectVal(otherClient)).isEqualTo("test_val");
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

            long baselineForced = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount()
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

                assertStatusBinary(cluster.get(1), true);
                long start = System.nanoTime();
                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("drain").asserts().success());

                drainFuture.get(20, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(1), false);
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

                assertThat(elapsedMillis)
                .as("drain should wait for the new grace period before force-closing the uncooperative client")
                .isGreaterThanOrEqualTo(2000);

                Awaitility.await()
                          .atMost(5, TimeUnit.SECONDS)
                          .until(() -> !client.isConnected());

                long forcedCount = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount()
                );
                assertThat(forcedCount)
                .as("ForcedDisconnects metric should count the uncooperative client")
                .isEqualTo(baselineForced + 1);
            }
        }
    }

    @Test
    public void testNonSubscribedConnectionGivesOverloadedExceptionDuringGracePeriod() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            // The subscribed client ignores the event, so the grace period runs for its full length.
            try (SimpleClient subscribed = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                       .protocolVersion(ProtocolVersion.V5)
                                                       .ignoreGracefulDisconnect()
                                                       .build();
                 SimpleClient nonSubscribed = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                          .protocolVersion(ProtocolVersion.V5)
                                                          .build())
            {
                subscribed.connect(false);
                subscribed.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
                nonSubscribed.connect(false);

                assertStatusBinary(cluster.get(1), true);
                CompletableFuture<Void> disableFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("disablebinary").asserts().success());

                // Wait until GRACEFUL_DISCONNECT has been sent, i.e. the grace period is running.
                Awaitility.await()
                          .atMost(15, TimeUnit.SECONDS)
                          .until(() -> cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()) == 1);
                assertStatusBinary(cluster.get(1), false);

                assertThat(selectVal(subscribed))
                .as("a subscribed connection is still served during the grace period")
                .isEqualTo("test_val");

                assertThatThrownBy(() -> selectVal(nonSubscribed))
                .as("a connection that did not subscribe is rejected as soon as the stop starts, as without graceful disconnect")
                .hasCauseInstanceOf(OverloadedException.class)
                .hasMessageContaining("Server is shutting down");

                disableFuture.get(30, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(1), false);
            }
        }
    }

    @Test
    public void testRequestGetsOverloadedExceptionWhenGracefulDisconnectDisabled() throws Exception
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(config ->
                                                  config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP, Feature.NETWORK)
                                                        .set("graceful_disconnect_enabled", false)
                                                        .set("native_transport_timeout", "5s"))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE ks.tbl (id int PRIMARY KEY, val text)");

            CountDownLatch requestInFlight = new CountDownLatch(1);
            CountDownLatch releaseRequest = new CountDownLatch(1);
            cluster.filters().outbound().verbs(Verb.READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                requestInFlight.countDown();
                Uninterruptibles.awaitUninterruptibly(releaseRequest, 60, TimeUnit.SECONDS);
                return false;
            }).drop();

            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient holder = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .build();
                 SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .build())
            {
                holder.connect(false);
                client.connect(false);
                CompletableFuture.runAsync(() ->
                    holder.execute(new QueryMessage("SELECT val FROM ks.tbl WHERE id = 1",
                                                    QueryOptions.forInternalCalls(ConsistencyLevel.ALL, Collections.emptyList()))));
                assertThat(requestInFlight.await(30, TimeUnit.SECONDS)).isTrue();

                assertStatusBinary(cluster.get(1), true);
                CompletableFuture<Void> disableFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("disablebinary").asserts().success());
                Awaitility.await()
                          .atMost(15, TimeUnit.SECONDS)
                          .until(() -> !cluster.get(1).callOnInstance(() ->
                                                                      CassandraDaemon.getInstanceForTesting().nativeTransportService().isRunning()));

                assertStatusBinary(cluster.get(1), false);
                assertThatThrownBy(() -> client.execute(new QueryMessage("SELECT release_version FROM system.local", QueryOptions.DEFAULT)))
                .as("a request sent while the native transport is stopping is rejected, as before graceful disconnect")
                .hasCauseInstanceOf(OverloadedException.class)
                .hasMessageContaining("Server is shutting down");

                disableFuture.get(30, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(1), false);
            }
            finally
            {
                releaseRequest.countDown();
            }
        }
    }

    /**
     * A connection that did not subscribe stays open until the end of the grace period, which is longer than
     * native_transport_timeout here. After native_transport_timeout has passed, it is still open and still
     * rejects requests with OverloadedException("Server is shutting down").
     */
    @Test
    public void testNonSubscribedConnectionIsRejectedAfterNativeTransportTimeoutDuringGracePeriod() throws Exception
    {
        long gracePeriodMillis = 10_000;
        long nativeTransportTimeoutMillis = 3_000;
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config ->
                                                  config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP)
                                                        .set("graceful_disconnect_enabled", true)
                                                        .set("graceful_disconnect_grace_period", gracePeriodMillis + "ms")
                                                        .set("native_transport_timeout", nativeTransportTimeoutMillis + "ms"))
                                      .start())
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            // The subscribed client ignores the event, so the grace period runs for its full length.
            try (SimpleClient subscribed = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                       .protocolVersion(ProtocolVersion.V5)
                                                       .ignoreGracefulDisconnect()
                                                       .build();
                 SimpleClient nonSubscribed = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                          .protocolVersion(ProtocolVersion.V5)
                                                          .build())
            {
                subscribed.connect(false);
                subscribed.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
                nonSubscribed.connect(false);

                assertStatusBinary(cluster.get(1), true);
                long start = System.nanoTime();
                CompletableFuture<Void> disableFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("disablebinary").asserts().success());

                // Wait past native_transport_timeout, measured from before the stop started.
                Awaitility.await()
                          .pollDelay(nativeTransportTimeoutMillis + 1_000, TimeUnit.MILLISECONDS)
                          .atMost(gracePeriodMillis, TimeUnit.MILLISECONDS)
                          .until(() -> cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()) == 1);

                assertStatusBinary(cluster.get(1), false);
                assertThat(nonSubscribed.isConnected())
                .as("a connection that did not subscribe is only closed at the end of the grace period")
                .isTrue();
                assertThatThrownBy(() -> nonSubscribed.execute(new QueryMessage("SELECT release_version FROM system.local", QueryOptions.DEFAULT)))
                .as("after native_transport_timeout, a connection that did not subscribe still rejects requests")
                .hasCauseInstanceOf(OverloadedException.class)
                .hasMessageContaining("Server is shutting down");
                assertThat(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start))
                .as("the request above was sent after native_transport_timeout and within the grace period")
                .isBetween(nativeTransportTimeoutMillis, gracePeriodMillis - 1_000);
                assertThat(disableFuture.isDone())
                .as("the stop is still in its grace period")
                .isFalse();

                disableFuture.get(30, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(1), false);
                Awaitility.await()
                          .atMost(5, TimeUnit.SECONDS)
                          .until(() -> !nonSubscribed.isConnected());
            }
        }
    }

    @Test
    public void testStopTakesLongerOfGracePeriodAndNativeTransportTimeout() throws Exception
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(config ->
                                                  config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP, Feature.NETWORK)
                                                        .set("graceful_disconnect_enabled", true)
                                                        .set("graceful_disconnect_grace_period", "6s")
                                                        .set("native_transport_timeout", "3s"))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE ks.tbl (id int PRIMARY KEY, val text)");

            // Hold a request on node 1's native request thread for longer than the whole stop, so that the
            // stop has to give up waiting for it at its deadline.
            CountDownLatch requestInFlight = new CountDownLatch(1);
            CountDownLatch releaseRequest = new CountDownLatch(1);
            cluster.filters().outbound().verbs(Verb.READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                requestInFlight.countDown();
                Uninterruptibles.awaitUninterruptibly(releaseRequest, 60, TimeUnit.SECONDS);
                return false;
            }).drop();

            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .ignoreGracefulDisconnect()
                                                   .build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
                CompletableFuture.runAsync(() ->
                    client.execute(new QueryMessage("SELECT val FROM ks.tbl WHERE id = 1",
                                                    QueryOptions.forInternalCalls(ConsistencyLevel.ALL, Collections.emptyList()))));
                assertThat(requestInFlight.await(30, TimeUnit.SECONDS)).isTrue();

                assertStatusBinary(cluster.get(1), true);
                long start = System.nanoTime();
                cluster.get(1).nodetoolResult("disablebinary").asserts().success();
                long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
                assertStatusBinary(cluster.get(1), false);

                // The 3s in-flight wait runs alongside the 6s grace period, so the stop takes about 6s, not 6s + 3s.
                assertThat(elapsedMillis)
                .as("the stop waits for the grace period")
                .isGreaterThanOrEqualTo(6000);
                assertThat(elapsedMillis)
                .as("the stop takes max(grace period, native_transport_timeout), not their sum")
                .isLessThan(8500);
            }
            finally
            {
                releaseRequest.countDown();
            }
        }
    }

    /**
     * Drains the CMS member while a DDL it coordinates is paused just before its commit to the cluster metadata
     * log. The DDL must still commit and be acknowledged during the grace period, because the CMS (and the
     * messaging it needs) is only shut down after the native transport has finished draining.
     */
    @Test
    public void testDrainCMSMemberWithInFlightSchemaChange() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(2, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            assertThat(ClusterUtils.getCMSMembers(cluster.get(1)))
            .as("node 1 is expected to be the CMS member")
            .contains(nativeAddr.getAddress().toString());

            Callable<Epoch> commitPaused = ClusterUtils.pauseBeforeCommit(cluster.get(1), t -> t.kind() == Transformation.Kind.SCHEMA_CHANGE);
            try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                CompletableFuture<Message.Response> ddl = CompletableFuture.supplyAsync(() ->
                    client.execute(new QueryMessage("CREATE TABLE ks.in_flight_ddl (id int PRIMARY KEY)", QueryOptions.DEFAULT)));
                commitPaused.call();

                assertStatusBinary(cluster.get(1), true);
                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                    cluster.get(1).nodetoolResult("drain").asserts().success());

                Awaitility.await()
                          .atMost(60, TimeUnit.SECONDS)
                          .until(client::isDraining);
                assertThat(ddl.isDone())
                .as("the schema change is still waiting to be committed when GRACEFUL_DISCONNECT arrives")
                .isFalse();
                assertStatusBinary(cluster.get(1), false);

                ClusterUtils.unpauseCommits(cluster.get(1));

                assertThat(ddl.get(30, TimeUnit.SECONDS))
                .as("a schema change in flight on a draining CMS member must commit")
                .isInstanceOf(ResultMessage.SchemaChange.class);

                drainFuture.get(60, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(1), false);
                assertStatusBinary(cluster.get(2), true);

                assertThat(client.isConnected())
                .as("the client closes its connection once its in-flight schema change has completed")
                .isFalse();
                long forcedCount = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount());
                assertThat(forcedCount).isEqualTo(0);

                Awaitility.await()
                          .atMost(30, TimeUnit.SECONDS)
                          .until(() -> cluster.get(2).callOnInstance(() -> Schema.instance.getTableMetadata("ks", "in_flight_ddl") != null));
            }
            finally
            {
                ClusterUtils.unpauseCommits(cluster.get(1));
            }
        }
    }

    /**
     * Issues a schema change on a non-CMS node during its grace period. The node has to forward the commit to
     * the CMS, which only works because messaging is still up while the native transport drains.
     */
    @Test
    public void testSchemaChangeDuringGracePeriod() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(2, true))
        {
            InetSocketAddress drainingAddr = cluster.get(2).config().broadcastAddress();
            assertThat(ClusterUtils.getCMSMembers(cluster.get(1)))
            .as("node 2 is expected not to be a CMS member")
            .doesNotContain(drainingAddr.getAddress().toString());

            try (SimpleClient client = SimpleClient.builder(drainingAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .ignoreGracefulDisconnect()
                                                   .build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                assertStatusBinary(cluster.get(2), true);
                CompletableFuture<Void> drainFuture = CompletableFuture.runAsync(() ->
                    cluster.get(2).nodetoolResult("drain").asserts().success());

                // Wait until GRACEFUL_DISCONNECT has been sent, i.e. the grace period is running.
                Awaitility.await()
                          .atMost(30, TimeUnit.SECONDS)
                          .until(() -> cluster.get(2).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()) == 1);
                assertStatusBinary(cluster.get(2), false);
                assertStatusBinary(cluster.get(1), true);

                assertThat(client.execute(new QueryMessage("CREATE TABLE ks.grace_period_ddl (id int PRIMARY KEY)", QueryOptions.DEFAULT)))
                .as("a schema change issued during the grace period is committed through the CMS")
                .isInstanceOf(ResultMessage.SchemaChange.class);

                assertThat(cluster.get(1).callOnInstance(() -> Schema.instance.getTableMetadata("ks", "grace_period_ddl") != null))
                .as("the CMS member has the new table")
                .isTrue();

                drainFuture.get(60, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(2), false);

                assertThat(client.isConnected())
                .as("the connection is force-closed once the grace period runs out")
                .isFalse();
            }
        }
    }

    /**
     * Decommissions a node with a subscribed client. The native transport is only stopped after the node has
     * left the ring, so during the grace period the client is talking to a node that is LEFT in cluster
     * metadata. Reads and writes coordinated by that node must still reach the remaining replicas.
     */
    @Test
    public void testDecommissionWithSubscribedClient() throws Exception
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(config ->
                                                  config.with(Feature.NATIVE_PROTOCOL, Feature.GOSSIP, Feature.NETWORK)
                                                        .set("graceful_disconnect_enabled", true)
                                                        .set("graceful_disconnect_grace_period", GRACE_PERIOD))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE ks.tbl (id int PRIMARY KEY, val text)");
            for (int i = 1; i <= 3; i++)
                cluster.get(i).executeInternal("INSERT INTO ks.tbl (id, val) VALUES (1, 'test_val')");

            InetSocketAddress leavingAddr = cluster.get(3).config().broadcastAddress();
            assertThat(ClusterUtils.getCMSMembers(cluster.get(1)))
            .as("node 3 is expected not to be a CMS member")
            .doesNotContain(leavingAddr.getAddress().toString());

            try (SimpleClient client = SimpleClient.builder(leavingAddr.getHostString(), 9042)
                                                   .protocolVersion(ProtocolVersion.V5)
                                                   .ignoreGracefulDisconnect()
                                                   .build())
            {
                client.connect(false);
                client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));

                assertStatusBinary(cluster.get(3), true);
                CompletableFuture<Void> decommissionFuture = CompletableFuture.runAsync(() ->
                    cluster.get(3).nodetoolResult("decommission", "--force").asserts().success());

                Awaitility.await()
                          .atMost(120, TimeUnit.SECONDS)
                          .until(() -> cluster.get(3).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()) == 1);

                String leavingState = cluster.get(3).callOnInstance(() -> {
                    ClusterMetadata metadata = ClusterMetadata.current();
                    return metadata.directory.peerState(metadata.myNodeId()).name();
                });
                assertThat(leavingState)
                .as("the native transport only drains once the node has left the ring")
                .isEqualTo(NodeState.LEFT.name());
                assertStatusBinary(cluster.get(3), false);

                QueryOptions all = QueryOptions.forInternalCalls(ConsistencyLevel.ALL, Collections.emptyList());
                assertThat(client.execute(new QueryMessage("INSERT INTO ks.tbl (id, val) VALUES (2, 'written_after_leave')", all)))
                .as("a write coordinated by the LEFT node during the grace period succeeds")
                .isInstanceOf(ResultMessage.Void.class);
                Message.Response read = client.execute(new QueryMessage("SELECT val FROM ks.tbl WHERE id = 1", all));
                assertThat(new String(((ResultMessage.Rows) read).result.rows.get(0).get(0), StandardCharsets.UTF_8))
                .as("a read coordinated by the LEFT node during the grace period succeeds")
                .isEqualTo("test_val");

                // The remaining nodes are now the only replicas, so both must have the write.
                for (int i = 1; i <= 2; i++)
                    assertThat(cluster.get(i).executeInternal("SELECT val FROM ks.tbl WHERE id = 2"))
                    .as("node %d has the write coordinated by the LEFT node", i)
                    .hasNumberOfRows(1);

                decommissionFuture.get(60, TimeUnit.SECONDS);
                assertStatusBinary(cluster.get(3), false);

                assertThat(client.isConnected())
                .as("the connection is force-closed once the grace period runs out")
                .isFalse();
                long forcedCount = cluster.get(3).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount());
                assertThat(forcedCount).isEqualTo(1);
            }
        }
    }

    /**
     * Runs disablebinary, enablebinary and disablebinary again, each time with an uncooperative subscribed client,
     * and checks that every stop goes through the whole graceful disconnect and every start serves clients again.
     */
    @Test
    public void testDisableEnableDisableBinaryWithGracefulDisconnect() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(1, true))
        {
            InetSocketAddress nativeAddr = cluster.get(1).config().broadcastAddress();
            long baselineForced = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount());

            for (int cycle = 1; cycle <= 2; cycle++)
            {
                assertThat(isNativeTransportRunning(cluster)).as("cycle %d: running before disablebinary", cycle).isTrue();
                assertStatusBinary(cluster.get(1), true);

                try (SimpleClient client = SimpleClient.builder(nativeAddr.getHostString(), 9042)
                                                       .protocolVersion(ProtocolVersion.V5)
                                                       .ignoreGracefulDisconnect()
                                                       .build())
                {
                    client.connect(false);
                    client.execute(new RegisterMessage(Collections.singletonList(Event.Type.GRACEFUL_DISCONNECT)));
                    assertThat(selectVal(client)).isEqualTo("test_val");

                    CompletableFuture<Void> disableFuture = CompletableFuture.runAsync(() ->
                        cluster.get(1).nodetoolResult("disablebinary").asserts().success());

                    // Every stop, not only the first, must go through the grace period.
                    Awaitility.await()
                              .atMost(15, TimeUnit.SECONDS)
                              .until(() -> cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()) == 1);
                    assertThat(isNativeTransportRunning(cluster)).as("cycle %d: not running while draining", cycle).isFalse();
                    assertStatusBinary(cluster.get(1), false);
                    assertThat(selectVal(client))
                    .as("cycle %d: the subscribed client is served during the grace period", cycle)
                    .isEqualTo("test_val");

                    disableFuture.get(30, TimeUnit.SECONDS);

                    // The server has closed the connection; the client notices asynchronously.
                    Awaitility.await()
                              .atMost(5, TimeUnit.SECONDS)
                              .until(() -> !client.isConnected());
                }

                assertThat(isNativeTransportRunning(cluster)).as("cycle %d: stopped after disablebinary", cycle).isFalse();
                assertStatusBinary(cluster.get(1), false);
                assertThat(canConnectAndQuery(cluster)).as("cycle %d: no new connections once stopped", cycle).isFalse();
                assertThat(cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getConnectionsDraining()))
                .as("cycle %d: the draining gauge settles back to 0", cycle)
                .isEqualTo(0);
                long forced = cluster.get(1).callOnInstance(() -> ClientMetrics.instance.getForcedDisconnectsCount());
                assertThat(forced).as("cycle %d: one forced disconnect per stop", cycle).isEqualTo(baselineForced + cycle);

                if (cycle == 1)
                {
                    cluster.get(1).nodetoolResult("enablebinary").asserts().success();
                    assertThat(isNativeTransportRunning(cluster)).as("running again after enablebinary").isTrue();
                    assertStatusBinary(cluster.get(1), true);
                    assertThat(canConnectAndQuery(cluster)).as("serving again after enablebinary").isTrue();
                    int subscribed = cluster.get(1).callOnInstance(() -> CassandraDaemon.getInstanceForTesting()
                                                                                        .nativeTransportService()
                                                                                        .getChannelsSubscribedToGracefulDisconnectCount());
                    assertThat(subscribed).as("no subscriptions carried over from before the restart").isEqualTo(0);
                }
            }
        }
    }

    /**
     * Runs drain while a disablebinary is still in its grace period. The drain must wait for that stop to complete
     * before it shuts down the rest of the node, instead of treating the native transport as already stopped and
     * stopping gossip and messaging while subscribed clients are still being served.
     */
    @Test
    public void testDrainWaitsForInProgressDisableBinary() throws Exception
    {
        try (Cluster cluster = buildMultiNodeCluster(1, true, "10s"))
        {
            try (SimpleClient client = connectUncooperativeSubscriber(cluster))
            {
                CompletableFuture<Void> disableFuture = nodetoolAsync(cluster, "disablebinary");
                awaitConnectionsDraining(cluster, 1);

                CompletableFuture<Void> drainFuture = nodetoolAsync(cluster, "drain");
                Awaitility.await()
                          .atMost(5, TimeUnit.SECONDS)
                          .until(() -> cluster.get(1).callOnInstance(() -> StorageService.instance.isDraining()));
                Uninterruptibles.sleepUninterruptibly(1, TimeUnit.SECONDS);

                assertThat(disableFuture).as("the disablebinary is still in its grace period").isNotDone();
                assertThat(drainFuture).as("the drain waits for the disablebinary").isNotDone();
                assertThat(cluster.get(1).callOnInstance(() -> Gossiper.instance.isEnabled()))
                .as("the drain has not stopped gossip while the grace period runs")
                .isTrue();
                assertThat(selectVal(client))
                .as("the subscribed client is still served while the drain waits")
                .isEqualTo("test_val");

                disableFuture.get(30, TimeUnit.SECONDS);
                drainFuture.get(60, TimeUnit.SECONDS);
            }

            assertThat(cluster.get(1).callOnInstance(() -> StorageService.instance.isDrained())).isTrue();
            assertThat(cluster.get(1).callOnInstance(() -> Gossiper.instance.isEnabled())).isFalse();
        }
    }
}
