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
package org.apache.cassandra.utils.jmx;

import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import javax.management.remote.rmi.RMIConnectorServer;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import javax.rmi.ssl.SslRMIServerSocketFactory;

import org.junit.Test;

import org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.security.DefaultSslContextFactory;
import org.apache.cassandra.security.TlsNamedGroups;
import org.apache.cassandra.transport.TlsTestUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

public class JmxSslRMIServerSocketFactoryTest
{
    private static final String[] TLS13 = { "TLSv1.3" };

    @Test
    public void requiredClientAuthRejectsClientWithoutCertificate() throws Exception
    {
        try (ServerSocket server = factory(ClientAuth.REQUIRED).createServerSocket(0))
        {
            assertThatThrownBy(() -> exchange(server, trustOnlyContext())).isInstanceOf(Exception.class);
        }
    }

    @Test
    public void requiredClientAuthAcceptsClientWithCertificate() throws Exception
    {
        try (ServerSocket server = factory(ClientAuth.REQUIRED).createServerSocket(0))
        {
            assertThat(exchange(server, mutualContext())).isNotEmpty();
        }
    }

    @Test
    public void optionalClientAuthAcceptsClientsWithAndWithoutCertificate() throws Exception
    {
        try (ServerSocket server = factory(ClientAuth.OPTIONAL).createServerSocket(0))
        {
            assertThat(exchange(server, trustOnlyContext())).isEmpty();
            assertThat(exchange(server, mutualContext())).isNotEmpty();
        }
    }

    @Test
    public void noClientAuthDoesNotRequestCertificate() throws Exception
    {
        try (ServerSocket server = factory(ClientAuth.NOT_REQUIRED).createServerSocket(0))
        {
            assertThat(exchange(server, mutualContext())).isEmpty();
        }
    }

    @Test
    public void readsContextForEveryConnection() throws Exception
    {
        SSLContext context = serverContext();
        AtomicInteger reads = new AtomicInteger();
        Supplier<SSLContext> supplier = () -> {
            reads.incrementAndGet();
            return context;
        };
        JmxSslRMIServerSocketFactory factory = new JmxSslRMIServerSocketFactory(InetAddress.getLoopbackAddress(), supplier, null, TLS13, ClientAuth.NOT_REQUIRED, null, null);
        int readsAtCreation = reads.get();
        try (ServerSocket server = factory.createServerSocket(0))
        {
            exchange(server, trustOnlyContext());
            exchange(server, trustOnlyContext());
        }
        assertThat(reads.get() - readsAtCreation).isEqualTo(2);
    }

    @Test
    public void appliesNamedGroups() throws Exception
    {
        assumeTrue(TlsNamedGroups.isSupportedByJdk());

        JmxSslRMIServerSocketFactory factory = new JmxSslRMIServerSocketFactory(InetAddress.getLoopbackAddress(), constant(serverContext()), null, TLS13,
                                                                                ClientAuth.REQUIRED, List.of("x25519"), null);
        try (ServerSocket listener = new ServerSocket(0, 1, InetAddress.getLoopbackAddress());
             Socket client = new Socket(InetAddress.getLoopbackAddress(), listener.getLocalPort());
             Socket plain = listener.accept())
        {
            SSLSocket socket = factory.wrap(plain);
            String[] groups = (String[]) SSLParameters.class.getMethod("getNamedGroups").invoke(socket.getSSLParameters());
            assertThat(groups).containsExactly("x25519");
            assertThat(socket.getNeedClientAuth()).isTrue();
        }
    }

    @Test
    public void namedGroupsFailOnOldJdk()
    {
        assumeFalse(TlsNamedGroups.isSupportedByJdk());

        assertThatThrownBy(() -> new JmxSslRMIServerSocketFactory(InetAddress.getLoopbackAddress(), constant(serverContext()), null, TLS13,
                                                                  ClientAuth.REQUIRED, List.of("x25519"), null))
        .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void unsupportedNamedGroupFailsAtConstruction()
    {
        assumeTrue(TlsNamedGroups.isSupportedByJdk());

        assertThatThrownBy(() -> new JmxSslRMIServerSocketFactory(InetAddress.getLoopbackAddress(), constant(serverContext()), null, TLS13,
                                                                  ClientAuth.REQUIRED, List.of("x25591"), null))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("x25591");
    }

    @Test
    public void bindsToGivenAddress() throws Exception
    {
        try (ServerSocket server = factory(ClientAuth.REQUIRED).createServerSocket(0))
        {
            assertThat(server.getInetAddress().isLoopbackAddress()).isTrue();
            assertThat(server.getReuseAddress()).isTrue();
        }
    }

    @Test
    public void isSslRMIServerSocketFactoryWithIdentityEquality() throws Exception
    {
        SSLContext context = serverContext();
        JmxSslRMIServerSocketFactory a = new JmxSslRMIServerSocketFactory(InetAddress.getLoopbackAddress(), constant(context), null, TLS13, ClientAuth.REQUIRED, null, null);
        JmxSslRMIServerSocketFactory b = new JmxSslRMIServerSocketFactory(InetAddress.getLoopbackAddress(), constant(context), null, TLS13, ClientAuth.REQUIRED, null, null);
        assertThat(a).isInstanceOf(SslRMIServerSocketFactory.class);
        assertThat(a.getNeedClientAuth()).isTrue();
        assertThat(a).isEqualTo(a).isNotEqualTo(b);
    }

    @Test
    public void defaultFactoryUsesOptionalClientAuth() throws Exception
    {
        Map<String, Object> env = new HashMap<>();
        ClientEncryptionOptions options = new ClientEncryptionOptions.Builder()
            .withEnabled(true)
            .withKeyStore(TlsTestUtils.SERVER_KEYSTORE_PATH)
            .withKeyStorePassword(TlsTestUtils.SERVER_KEYSTORE_PASSWORD)
            .withTrustStore(TlsTestUtils.SERVER_TRUSTSTORE_PATH)
            .withTrustStorePassword(TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD)
            .withRequireClientAuth(ClientAuth.OPTIONAL)
            .build();
        new DefaultJmxSocketFactory().configureSslServerSocketFactory(env, InetAddress.getLoopbackAddress(), options, constant(serverContext()));
        Object factory = env.get(RMIConnectorServer.RMI_SERVER_SOCKET_FACTORY_ATTRIBUTE);
        assertThat(factory).isInstanceOf(JmxSslRMIServerSocketFactory.class);
        assertThat(((JmxSslRMIServerSocketFactory) factory).getClientAuth()).isEqualTo(ClientAuth.OPTIONAL);
    }

    private static JmxSslRMIServerSocketFactory factory(ClientAuth clientAuth) throws Exception
    {
        return new JmxSslRMIServerSocketFactory(InetAddress.getLoopbackAddress(), constant(serverContext()), null, TLS13, clientAuth, null, null);
    }

    private static Supplier<SSLContext> constant(SSLContext context)
    {
        AtomicReference<SSLContext> ref = new AtomicReference<>(context);
        return ref::get;
    }

    private static SSLContext serverContext() throws Exception
    {
        return new DefaultSslContextFactory(storeConfig()).createJSSESslContext(ClientAuth.REQUIRED);
    }

    private static SSLContext mutualContext() throws Exception
    {
        return new DefaultSslContextFactory(storeConfig()).createJSSESslContext(ClientAuth.REQUIRED);
    }

    private static SSLContext trustOnlyContext() throws Exception
    {
        KeyStore trustStore = KeyStore.getInstance("JKS");
        try (InputStream in = Files.newInputStream(new File(TlsTestUtils.SERVER_TRUSTSTORE_PATH).toPath()))
        {
            trustStore.load(in, TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD.toCharArray());
        }
        TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        tmf.init(trustStore);
        SSLContext context = SSLContext.getInstance("TLS");
        context.init(null, tmf.getTrustManagers(), null);
        return context;
    }

    private static Map<String, Object> storeConfig()
    {
        Map<String, Object> config = new HashMap<>();
        config.put("keystore", TlsTestUtils.SERVER_KEYSTORE_PATH);
        config.put("keystore_password", TlsTestUtils.SERVER_KEYSTORE_PASSWORD);
        config.put("truststore", TlsTestUtils.SERVER_TRUSTSTORE_PATH);
        config.put("truststore_password", TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD);
        return config;
    }

    /**
     * Connects to the server with the given client context, completes a handshake and a one-byte round trip,
     * and returns the client certificates the server saw (empty if none).
     */
    private static Certificate[] exchange(ServerSocket server, SSLContext clientContext) throws Exception
    {
        AtomicReference<Object> serverResult = new AtomicReference<>();
        Thread acceptor = new Thread(() -> {
            try (SSLSocket accepted = (SSLSocket) server.accept())
            {
                accepted.setSoTimeout(10_000);
                int read = accepted.getInputStream().read();
                Certificate[] peer;
                try
                {
                    peer = accepted.getSession().getPeerCertificates();
                }
                catch (SSLPeerUnverifiedException e)
                {
                    peer = new Certificate[0];
                }
                accepted.getOutputStream().write(read);
                accepted.getOutputStream().flush();
                serverResult.set(peer);
            }
            catch (Exception e)
            {
                serverResult.set(e);
            }
        });
        acceptor.start();

        try (SSLSocket client = (SSLSocket) clientContext.getSocketFactory().createSocket(InetAddress.getLoopbackAddress(), server.getLocalPort()))
        {
            client.setSoTimeout(10_000);
            client.setEnabledProtocols(TLS13);
            client.getOutputStream().write(42);
            client.getOutputStream().flush();
            // With TLS 1.3 a rejected client certificate only surfaces on the next read
            if (client.getInputStream().read() != 42)
                throw new IllegalStateException("Unexpected echo");
        }
        finally
        {
            acceptor.join(10_000);
        }

        Object result = serverResult.get();
        if (result instanceof Exception)
            throw (Exception) result;
        return (Certificate[]) result;
    }
}
