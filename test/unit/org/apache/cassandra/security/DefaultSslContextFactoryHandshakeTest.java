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

import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.ReferenceCountedOpenSslContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslHandler;
import io.netty.handler.ssl.util.SelfSignedCertificate;
import io.netty.util.ReferenceCountUtil;
import org.apache.cassandra.config.DatabaseDescriptor;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * A server with an EC certificate and a cipher suite list mixing an RSA TLSv1.2 suite with TLSv1.3 suites must
 * complete a TLSv1.3 handshake when both TLSv1.2 and TLSv1.3 are accepted (CASSANDRA-21919).
 */
public class DefaultSslContextFactoryHandshakeTest
{
    private static final String PASSWORD = "cassandra";

    // Upper bound on the number of rounds of bytes exchanged between client and server before giving up
    private static final int MAX_HANDSHAKE_ROUNDS = 100;

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void tls13HandshakeWithEcCertAndMixedCipherSuites() throws Exception
    {
        assumeTrue("The failure is specific to the OpenSSL (netty-tcnative) provider", OpenSsl.isAvailable());

        SelfSignedCertificate cert = new SelfSignedCertificate("localhost", new SecureRandom(), "EC", 256);
        String keystore = writeKeystore(cert);

        Map<String, Object> config = new HashMap<>();
        config.put("keystore", keystore);
        config.put("keystore_password", PASSWORD);
        config.put("truststore", keystore);
        config.put("truststore_password", PASSWORD);
        config.put("store_type", "PKCS12");
        config.put("accepted_protocols", Arrays.asList("TLSv1.2", "TLSv1.3"));
        config.put("cipher_suites", Arrays.asList("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256",
                                                  "TLS_AES_128_GCM_SHA256",
                                                  "TLS_AES_256_GCM_SHA384"));

        DefaultSslContextFactory factory = new DefaultSslContextFactory(config);
        SslContext serverContext = factory.createNettySslContext(false,
                                                                 ISslContextFactory.SocketType.SERVER,
                                                                 SSLFactory.LoggingCipherSuiteFilter.QUIET_FILTER);
        // OpenSsl.isAvailable() only says that Netty can load tcnative, Cassandra can still select the JDK provider
        // (e.g. when DISABLE_TCACTIVE_OPENSSL is set), in which case this test would not exercise the native code
        assertTrue("Expected an OpenSSL server context but got " + serverContext.getClass().getName(),
                   serverContext instanceof ReferenceCountedOpenSslContext);
        SslContext clientContext = SslContextBuilder.forClient()
                                                    .trustManager(cert.cert())
                                                    .protocols("TLSv1.3")
                                                    .build();

        EmbeddedChannel server = new EmbeddedChannel(serverContext.newHandler(UnpooledByteBufAllocator.DEFAULT));
        EmbeddedChannel client = new EmbeddedChannel(clientContext.newHandler(UnpooledByteBufAllocator.DEFAULT,
                                                                              "localhost", 0));
        try
        {
            SslHandler serverHandler = server.pipeline().get(SslHandler.class);
            SslHandler clientHandler = client.pipeline().get(SslHandler.class);

            handshake(client, server, serverHandler, clientHandler);

            assertTrue("server handshake should succeed: " + serverHandler.handshakeFuture().cause(),
                       serverHandler.handshakeFuture().isSuccess());
            assertTrue("client handshake should succeed: " + clientHandler.handshakeFuture().cause(),
                       clientHandler.handshakeFuture().isSuccess());
            assertEquals("TLSv1.3", clientHandler.engine().getSession().getProtocol());
        }
        finally
        {
            client.finishAndReleaseAll();
            server.finishAndReleaseAll();
            ReferenceCountUtil.release(clientContext);
            ReferenceCountUtil.release(serverContext);
        }
    }

    private static void handshake(EmbeddedChannel client, EmbeddedChannel server, SslHandler serverHandler, SslHandler clientHandler)
    {
        // Shuttle outbound bytes between the two channels until both sides are done, or give up.
        for (int i = 0; i < MAX_HANDSHAKE_ROUNDS && !(serverHandler.handshakeFuture().isDone() && clientHandler.handshakeFuture().isDone()); i++)
        {
            shuttle(client, server);
            shuttle(server, client);
        }
    }

    private static void shuttle(EmbeddedChannel from, EmbeddedChannel to)
    {
        ByteBuf buf;
        while ((buf = from.readOutbound()) != null)
            to.writeInbound(buf);
        from.flush();
    }

    private String writeKeystore(SelfSignedCertificate cert) throws Exception
    {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        ks.load(null, null);
        ks.setKeyEntry("cassandra", cert.key(), PASSWORD.toCharArray(), new Certificate[]{ cert.cert() });
        // A trusted certificate entry lets the same file also be used as the truststore
        ks.setCertificateEntry("trusted", cert.cert());
        Path file = tmp.newFile("ec.p12").toPath();
        try (OutputStream out = Files.newOutputStream(file))
        {
            ks.store(out, PASSWORD.toCharArray());
        }
        return file.toAbsolutePath().toString();
    }
}
