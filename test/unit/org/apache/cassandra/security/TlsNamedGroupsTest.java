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
package org.apache.cassandra.security;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;

import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.config.YamlConfigurationLoader;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.transport.TlsTestUtils;

import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.SslContext;
import io.netty.util.ReferenceCountUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.DISABLE_TCACTIVE_OPENSSL;
import static org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assume.assumeFalse;
import static org.junit.Assume.assumeTrue;

public class TlsNamedGroupsTest
{
    private static final String HYBRID_PQ_GROUP = "X25519MLKEM768";

    private static Map<String, Object> config(String... namedGroups)
    {
        Map<String, Object> config = new HashMap<>();
        config.put("keystore", TlsTestUtils.SERVER_KEYSTORE_PATH);
        config.put("keystore_password", TlsTestUtils.SERVER_KEYSTORE_PASSWORD);
        config.put("truststore", TlsTestUtils.SERVER_TRUSTSTORE_PATH);
        config.put("truststore_password", TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD);
        config.put("require_client_auth", "true");
        config.put("accepted_protocols", List.of("TLSv1.3"));
        if (namedGroups.length > 0)
            config.put("named_groups", Arrays.asList(namedGroups));
        return config;
    }

    private static SslContext context(Map<String, Object> config, ISslContextFactory.SocketType socketType) throws SSLException
    {
        return new DefaultSslContextFactory(config).createNettySslContext(REQUIRED, socketType, SSLFactory.LoggingCipherSuiteFilter.QUIET_FILTER);
    }

    @Test
    public void encryptionOptionsCarryNamedGroups()
    {
        EncryptionOptions.ClientEncryptionOptions withGroups = new EncryptionOptions.ClientEncryptionOptions.Builder()
                                                               .withNamedGroups(List.of(HYBRID_PQ_GROUP, "x25519"))
                                                               .build();
        EncryptionOptions.ClientEncryptionOptions withoutGroups = new EncryptionOptions.ClientEncryptionOptions.Builder().build();

        assertThat(withGroups.getNamedGroups()).containsExactly(HYBRID_PQ_GROUP, "x25519");
        assertThat(withoutGroups.getNamedGroups()).isNull();
        assertThat(withGroups).isNotEqualTo(withoutGroups);
        assertThat(new EncryptionOptions.ClientEncryptionOptions.Builder(withGroups).build()).isEqualTo(withGroups);
    }

    @Test
    public void namedGroupsAreParsedFromYaml() throws Exception
    {
        Path yaml = Files.createTempFile("named-groups", ".yaml");
        try
        {
            Files.writeString(yaml, "client_encryption_options:\n" +
                                    "  named_groups: [" + HYBRID_PQ_GROUP + ", x25519]\n" +
                                    "server_encryption_options:\n" +
                                    "  named_groups: [" + HYBRID_PQ_GROUP + ", x25519]\n");
            Config config = new YamlConfigurationLoader().loadConfig(yaml.toUri().toURL());
            assertThat(config.client_encryption_options.applyConfig().getNamedGroups()).containsExactly(HYBRID_PQ_GROUP, "x25519");
            assertThat(config.server_encryption_options.applyConfig().getNamedGroups()).containsExactly(HYBRID_PQ_GROUP, "x25519");
        }
        finally
        {
            Files.delete(yaml);
        }
    }

    @Test
    public void openSslNegotiatesHybridPostQuantumGroup() throws Exception
    {
        assumeTrue(OpenSsl.isAvailable());

        SslContext server = context(config(HYBRID_PQ_GROUP), ISslContextFactory.SocketType.SERVER);
        SslContext client = context(config(HYBRID_PQ_GROUP), ISslContextFactory.SocketType.CLIENT);
        try
        {
            // Each side offers only the hybrid group, so a completed handshake must have used it
            handshake(client.newEngine(ByteBufAllocator.DEFAULT), server.newEngine(ByteBufAllocator.DEFAULT));
        }
        finally
        {
            ReferenceCountUtil.release(server);
            ReferenceCountUtil.release(client);
        }
    }

    @Test
    public void openSslFailsHandshakeWithoutCommonGroup() throws Exception
    {
        assumeTrue(OpenSsl.isAvailable());

        SslContext server = context(config("x25519"), ISslContextFactory.SocketType.SERVER);
        SslContext client = context(config(HYBRID_PQ_GROUP), ISslContextFactory.SocketType.CLIENT);
        try
        {
            assertThatThrownBy(() -> handshake(client.newEngine(ByteBufAllocator.DEFAULT), server.newEngine(ByteBufAllocator.DEFAULT)))
            .isInstanceOf(SSLException.class);
        }
        finally
        {
            ReferenceCountUtil.release(server);
            ReferenceCountUtil.release(client);
        }
    }

    @Test
    public void openSslRejectsUnknownGroup()
    {
        assumeTrue(OpenSsl.isAvailable());

        assertThatThrownBy(() -> context(config("not-a-group"), ISslContextFactory.SocketType.SERVER))
        .isInstanceOf(SSLException.class);
    }

    @Test
    public void jdkProviderAppliesGroupsToEngines() throws Exception
    {
        assumeTrue(TlsNamedGroups.isSupportedByJdk());

        try (WithProperties ignored = new WithProperties().set(DISABLE_TCACTIVE_OPENSSL, true))
        {
            SslContext server = context(config("x25519", "secp256r1"), ISslContextFactory.SocketType.SERVER);
            SSLEngine engine = server.newEngine(ByteBufAllocator.DEFAULT);
            String[] groups = (String[]) SSLParameters.class.getMethod("getNamedGroups").invoke(engine.getSSLParameters());
            assertThat(groups).containsExactly("x25519", "secp256r1");
        }
    }

    @Test
    public void jdkProviderRejectsUnsupportedGroup()
    {
        assumeTrue(TlsNamedGroups.isSupportedByJdk());

        try (WithProperties ignored = new WithProperties().set(DISABLE_TCACTIVE_OPENSSL, true))
        {
            // JSSE would otherwise silently drop the unknown group and negotiate x25519
            assertThatThrownBy(() -> context(config("x25591", "x25519"), ISslContextFactory.SocketType.SERVER))
            .isInstanceOf(SSLException.class)
            .hasMessageContaining("x25591");
        }
    }

    @Test
    public void jdkProviderRejectsDuplicateGroup()
    {
        assumeTrue(TlsNamedGroups.isSupportedByJdk());

        try (WithProperties ignored = new WithProperties().set(DISABLE_TCACTIVE_OPENSSL, true))
        {
            assertThatThrownBy(() -> context(config("x25519", "x25519"), ISslContextFactory.SocketType.SERVER))
            .isInstanceOf(SSLException.class);
            assertThatThrownBy(() -> context(config("x25519", "X25519"), ISslContextFactory.SocketType.SERVER))
            .isInstanceOf(SSLException.class);
        }
    }

    @Test
    public void jdkProviderRejectsGroupsOnOldJdk()
    {
        assumeFalse(TlsNamedGroups.isSupportedByJdk());

        try (WithProperties ignored = new WithProperties().set(DISABLE_TCACTIVE_OPENSSL, true))
        {
            assertThatThrownBy(() -> context(config("x25519"), ISslContextFactory.SocketType.SERVER))
            .isInstanceOf(SSLException.class)
            .hasMessageContaining("jdk.tls.namedGroups");
        }
    }

    @Test
    public void noGroupsLeavesProviderDefaults() throws Exception
    {
        try (WithProperties ignored = new WithProperties().set(DISABLE_TCACTIVE_OPENSSL, true))
        {
            SslContext server = context(config(), ISslContextFactory.SocketType.SERVER);
            assertThat(server.newEngine(ByteBufAllocator.DEFAULT)).isNotNull();
        }
    }

    /**
     * Runs a TLS handshake between two engines in memory, throwing if either side fails it.
     */
    private static void handshake(SSLEngine client, SSLEngine server) throws SSLException
    {
        client.setUseClientMode(true);
        server.setUseClientMode(false);

        int packetSize = Math.max(client.getSession().getPacketBufferSize(), server.getSession().getPacketBufferSize());
        int appSize = Math.max(client.getSession().getApplicationBufferSize(), server.getSession().getApplicationBufferSize());
        ByteBuffer clientToServer = ByteBuffer.allocate(packetSize);
        ByteBuffer serverToClient = ByteBuffer.allocate(packetSize);
        ByteBuffer clientApp = ByteBuffer.allocate(appSize);
        ByteBuffer serverApp = ByteBuffer.allocate(appSize);
        ByteBuffer empty = ByteBuffer.allocate(0);

        client.beginHandshake();
        server.beginHandshake();
        for (int i = 0; i < 100; i++)
        {
            if (isDone(client) && isDone(server))
                return;

            step(client, empty, clientToServer, serverToClient, clientApp);
            step(server, empty, serverToClient, clientToServer, serverApp);
        }
        throw new SSLException("Handshake did not complete");
    }

    private static boolean isDone(SSLEngine engine)
    {
        SSLEngineResult.HandshakeStatus status = engine.getHandshakeStatus();
        return status == SSLEngineResult.HandshakeStatus.NOT_HANDSHAKING || status == SSLEngineResult.HandshakeStatus.FINISHED;
    }

    private static void step(SSLEngine engine, ByteBuffer empty, ByteBuffer out, ByteBuffer in, ByteBuffer app) throws SSLException
    {
        runDelegatedTasks(engine);
        engine.wrap(empty, out);
        runDelegatedTasks(engine);
        in.flip();
        engine.unwrap(in, app);
        in.compact();
        runDelegatedTasks(engine);
    }

    private static void runDelegatedTasks(SSLEngine engine)
    {
        Runnable task;
        while ((task = engine.getDelegatedTask()) != null)
            task.run();
    }
}
