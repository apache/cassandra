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

package org.apache.cassandra.distributed.test.auth;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import com.datastax.driver.core.EndPoint;
import com.datastax.driver.core.PlainTextAuthProvider;
import org.assertj.core.api.Assertions;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.auth.PasswordAuthenticator;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.util.Auth;
import org.apache.cassandra.exceptions.AuthenticationException;
import org.apache.cassandra.metrics.DefaultNameFactory;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.AuthResponse;
import org.apache.cassandra.transport.messages.AuthSuccess;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.metrics.CassandraMetricsRegistry.Metrics;

public class NativeTransportAuthenticationTimeoutTest extends TestBaseImpl
{
    private static final long AUTH_TIMEOUT_MS = 2000;
    private static final String TIMEOUT_LOG_MSG = "Closing unauthenticated client connection";

    @BeforeClass
    public static void setupClient()
    {
        DatabaseDescriptor.clientInitialization();
    }

    @Test
    public void unauthenticatedConnectionShouldTimeout() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            InetSocketHost host = hostAndPort(cluster);
            long mark = cluster.get(1).logs().mark();

            try (SimpleClient client = new SimpleClient(host.address, host.port))
            {
                client.establishConnection();
                Assertions.assertThat(client.isOpen())
                          .as("Connection should initially be open")
                          .isTrue();

                assertConnectionEventuallyCloses(client);
            }

            cluster.get(1).logs().watchFor(mark, TIMEOUT_LOG_MSG);
        }
    }

    @Test
    public void incompleteAuthenticationShouldTimeout() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            InetSocketHost host = hostAndPort(cluster);
            long mark = cluster.get(1).logs().mark();

            try (SimpleClient client = new SimpleClient(host.address, host.port))
            {
                client.connect(false);
                Assertions.assertThat(client.isOpen())
                          .as("Connection should initially be open")
                          .isTrue();

                assertConnectionEventuallyCloses(client);
            }

            cluster.get(1).logs().watchFor(mark, TIMEOUT_LOG_MSG);
        }
    }

    @Test
    public void successfulAuthenticationShouldNotTimeout() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            InetSocketHost host = hostAndPort(cluster);
            try (SimpleClient client = new SimpleClient(host.address, host.port))
            {
                client.connect(false);
                AuthSuccess response = (AuthSuccess) client.execute(new AuthResponse(
                getToken("cassandra", "cassandra")));
                Assertions.assertThat(response)
                          .as("Expected successful authentication")
                          .isNotNull();
                Assertions.assertThat(client.isOpen())
                          .as("Authenticated connection should remain open")
                          .isTrue();

                TimeUnit.MILLISECONDS.sleep(AUTH_TIMEOUT_MS + 500);

                Assertions.assertThat(client.isOpen())
                          .as("Authenticated connection must not be closed by authentication timeout")
                          .isTrue();

                client.execute("SELECT * FROM system.local", ConsistencyLevel.ONE);
            }

            Assertions.assertThat(cluster.get(1).logs().grep(TIMEOUT_LOG_MSG).getResult())
                      .as("Timeout log should not appear for successfully authenticated connections")
                      .isEmpty();
        }
    }

    @Test
    public void failedAuthenticationShouldEventuallyTimeout() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            InetSocketHost host = hostAndPort(cluster);
            long mark = cluster.get(1).logs().mark();

            try (SimpleClient client = new SimpleClient(host.address, host.port))
            {
                client.connect(false);
                Assertions.assertThatThrownBy(() -> client.execute(new AuthResponse(
                          getToken("cassandra", "wrong_password"))))
                          .hasRootCauseInstanceOf(AuthenticationException.class);
                assertConnectionEventuallyCloses(client);
            }
            cluster.get(1).logs().watchFor(mark, TIMEOUT_LOG_MSG);
        }
    }

    @Test
    public void earlyClientDisconnectShouldCancelTimeoutWithoutLoggingWarning() throws Exception
    {
        try (Cluster cluster = startCluster())
        {
            InetSocketHost host = hostAndPort(cluster);
            long mark = cluster.get(1).logs().mark();

            // Connect and close immediately
            try (SimpleClient client = new SimpleClient(host.address, host.port))
            {
                client.establishConnection();
                Assertions.assertThat(client.isOpen()).isTrue();
            } // client closes here via try-with-resources

            TimeUnit.MILLISECONDS.sleep(AUTH_TIMEOUT_MS + 500);
            Assertions.assertThat(cluster.get(1).logs().grep(mark, TIMEOUT_LOG_MSG).getResult())
                      .as("Timeout log should not appear if client disconnected voluntarily")
                      .isEmpty();
        }
    }

    @Test
    public void unauthenticatedConnectionShouldNotTimeoutWhenDisabled() throws Exception
    {
        try (Cluster cluster = init(Cluster.build().withNodes(1)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                                                       .set("authenticator", "PasswordAuthenticator")
                                                                       .set("native_transport_auth_timeout", "0ms"))
                                           .start()))
        {
            InetSocketHost host = hostAndPort(cluster);
            try (SimpleClient client = new SimpleClient(host.address, host.port))
            {
                client.establishConnection();
                Assertions.assertThat(client.isOpen()).isTrue();

                TimeUnit.MILLISECONDS.sleep(AUTH_TIMEOUT_MS + 500);

                Assertions.assertThat(client.isOpen())
                          .as("Connection should remain open when auth timeout is disabled (0ms)")
                          .isTrue();
            }

            Assertions.assertThat(cluster.get(1).logs().grep(TIMEOUT_LOG_MSG).getResult())
                      .as("Timeout log should not appear when feature is disabled")
                      .isEmpty();
        }
    }

    @Test
    public void queuedAuthForClosedConnectionShouldBeSkipped() throws Exception
    {
        int queued = 5;
        try (Cluster cluster = init(Cluster.build().withNodes(1)
                                           .withInstanceInitializer(SlowCheckpw::install)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                                                       .set("authenticator", "PasswordAuthenticator")
                                                                       .set("native_transport_max_auth_threads", 1)
                                                                       .set("native_transport_auth_timeout", AUTH_TIMEOUT_MS + "ms"))
                                           .start()))
        {
            Auth.waitForExistingRoles(cluster.get(1));
            InetSocketHost host = hostAndPort(cluster);
            List<SimpleClient> clients = new ArrayList<>();
            // SimpleClient.execute blocks until a response or its timeout, so each client needs its own thread
            ExecutorService executor = Executors.newFixedThreadPool(queued + 1);
            try
            {
                for (int i = 0; i <= queued; i++)
                {
                    SimpleClient client = new SimpleClient(host.address, host.port);
                    clients.add(client);
                    client.connect(false);
                }

                // The first auth holds the only auth thread past the auth timeout, so the others wait in the queue
                // until the auth timeout has closed their connections.
                cluster.get(1).runOnInstance(() -> SlowCheckpw.enabled = true);
                for (SimpleClient client : clients)
                {
                    executor.submit(() -> client.execute(new AuthResponse(getToken("cassandra", "cassandra"))));
                    TimeUnit.MILLISECONDS.sleep(100);
                }

                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (closedBeforeProcessing(cluster) < queued && System.nanoTime() < deadline)
                    Thread.sleep(25);

                Assertions.assertThat(closedBeforeProcessing(cluster)).isEqualTo(queued);
                Assertions.assertThat(cluster.get(1).callOnInstance(() -> SlowCheckpw.calls.get()))
                          .as("No password checks should run for closed connections")
                          .isEqualTo(1);
            }
            finally
            {
                executor.shutdownNow();
                executor.awaitTermination(10, TimeUnit.SECONDS);
                clients.forEach(SimpleClient::close);
            }
        }
    }

    private static long closedBeforeProcessing(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> Metrics.meter(new DefaultNameFactory("Client").createMetricName("ClosedBeforeProcessing")).getCount());
    }

    public static class SlowCheckpw
    {
        static volatile boolean enabled;
        static final AtomicInteger calls = new AtomicInteger();

        public static void install(ClassLoader cl, Integer node)
        {
            new ByteBuddy().rebase(PasswordAuthenticator.class)
                           .method(named("checkpw"))
                           .intercept(MethodDelegation.to(SlowCheckpw.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        public static boolean checkpw(String password, String hash, @SuperCall Callable<Boolean> zuper) throws Exception
        {
            if (enabled)
            {
                calls.incrementAndGet();
                TimeUnit.MILLISECONDS.sleep(AUTH_TIMEOUT_MS + 1000);
            }
            return zuper.call();
        }
    }

    private static Cluster startCluster() throws IOException
    {
        Cluster cluster = init(Cluster.build().withNodes(1)
                                      .withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                                                  .set("authenticator", "PasswordAuthenticator")
                                                                  .set("native_transport_auth_timeout",
                                                                       AUTH_TIMEOUT_MS + "ms"))
                                      .start());
        // the default superuser is created asynchronously after a node starts
        Auth.waitForExistingRoles(cluster.get(1));
        return cluster;
    }

    /**
     * @return token of SASL PLAIN mechanism as a client sends it in AUTH_RESPONSE message
     */
    private static byte[] getToken(String username, String password)
    {
        return new PlainTextAuthProvider(username, password).newAuthenticator((EndPoint) null, null).initialResponse();
    }

    private static void assertConnectionEventuallyCloses(SimpleClient client)
    throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);

        while (client.isOpen() && System.nanoTime() < deadline)
            Thread.sleep(25);

        Assertions.assertThat(client.isOpen())
                  .as("Connection should close when authentication is not completed")
                  .isFalse();
    }

    private static InetSocketHost hostAndPort(Cluster cluster)
    {
        String address = cluster.get(1).config()
                                .broadcastAddress()
                                .getAddress()
                                .getHostAddress();
        int port = cluster.get(1).callOnInstance(DatabaseDescriptor::getNativeTransportPort);
        return new InetSocketHost(address, port);
    }

    private static class InetSocketHost
    {
        final String address;
        final int port;

        InetSocketHost(String address, int port)
        {
            this.address = address;
            this.port = port;
        }
    }
}
