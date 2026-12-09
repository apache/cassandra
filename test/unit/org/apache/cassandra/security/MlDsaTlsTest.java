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

import java.io.IOException;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.Security;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;

import org.bouncycastle.asn1.x509.KeyPurposeId;
import org.bouncycastle.jce.provider.BouncyCastleProvider;
import org.bouncycastle.jsse.provider.BouncyCastleJsseProvider;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.auth.SpiffeCertificateValidator;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.tls.CertificateBuilder;
import org.apache.cassandra.utils.tls.CertificateBundle;

import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.SslContext;
import io.netty.util.ReferenceCountUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.DISABLE_TCACTIVE_OPENSSL;
import static org.apache.cassandra.config.CassandraRelevantProperties.JDK_TLS_CLIENT_SIGNATURE_SCHEMES;
import static org.apache.cassandra.config.CassandraRelevantProperties.JDK_TLS_SERVER_SIGNATURE_SCHEMES;
import static org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth.REQUIRED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assume.assumeTrue;

/**
 * Post-quantum mutual TLS authenticated with ML-DSA certificates, through BouncyCastle's JSSE provider.
 */
@RunWith(Parameterized.class)
public class MlDsaTlsTest
{
    private static final String CLIENT_IDENTITY = "spiffe://cassandra.apache.org/test/client";
    private static final String SERVER_IDENTITY = "spiffe://cassandra.apache.org/test/server";
    private static final char[] PASSWORD = "cassandra".toCharArray();

    @Parameterized.Parameter
    public String variant;

    private Path serverKeystore;
    private Path clientKeystore;
    private Path truststore;
    private Path serverPem;
    private Path clientPem;
    private Path trustPem;

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> variants()
    {
        return Arrays.asList(new Object[]{ "ML-DSA-44" }, new Object[]{ "ML-DSA-65" }, new Object[]{ "ML-DSA-87" });
    }

    private static WithProperties signatureSchemeProperties;

    @BeforeClass
    public static void registerBouncyCastle()
    {
        // Provides ML-DSA keys to the key stores on JDKs without them
        Security.addProvider(new BouncyCastleProvider());

        // Before Java 19 signature schemes can only be set JVM-wide, before the JSSE provider reads them
        signatureSchemeProperties = new WithProperties();
        if (!TlsSignatureSchemes.isSupportedByJdk())
        {
            signatureSchemeProperties.set(JDK_TLS_SERVER_SIGNATURE_SCHEMES, "mldsa44,mldsa65,mldsa87");
            signatureSchemeProperties.set(JDK_TLS_CLIENT_SIGNATURE_SCHEMES, "mldsa44,mldsa65,mldsa87");
        }
    }

    @AfterClass
    public static void unregisterBouncyCastle()
    {
        signatureSchemeProperties.close();
        Security.removeProvider(BouncyCastleProvider.PROVIDER_NAME);
    }

    @Before
    public void createCertificates() throws Exception
    {
        Path dir = Files.createTempDirectory("mldsa");
        CertificateBundle ca = new CertificateBuilder().mlDsaAlgorithm(variant)
                                                       .subject("CN=Test ML-DSA CA")
                                                       .isCertificateAuthority(true)
                                                       .buildSelfSigned();
        CertificateBundle server = new CertificateBuilder().mlDsaAlgorithm(variant)
                                                           .subject("CN=localhost")
                                                           .addSanUriName(SERVER_IDENTITY)
                                                           // Strict PKI: each key is only usable in the role it has
                                                           .extendedKeyUsage(KeyPurposeId.id_kp_serverAuth)
                                                           .buildIssuedBy(ca);
        CertificateBundle client = new CertificateBuilder().mlDsaAlgorithm(variant)
                                                           .subject("CN=client")
                                                           .addSanUriName(CLIENT_IDENTITY)
                                                           .extendedKeyUsage(KeyPurposeId.id_kp_clientAuth)
                                                           .buildIssuedBy(ca);
        serverKeystore = server.toTempKeyStorePath(dir, PASSWORD, PASSWORD);
        clientKeystore = client.toTempKeyStorePath(dir, PASSWORD, PASSWORD);

        KeyStore trust = KeyStore.getInstance("PKCS12");
        trust.load(null, null);
        trust.setCertificateEntry("ca", ca.certificate());
        truststore = Files.createTempFile(dir, "trust", ".p12");
        try (OutputStream out = Files.newOutputStream(truststore))
        {
            trust.store(out, PASSWORD);
        }

        serverPem = writePem(dir, "server", server);
        clientPem = writePem(dir, "client", client);
        trustPem = Files.createTempFile(dir, "trust", ".pem");
        Files.writeString(trustPem, pem("CERTIFICATE", ca.certificate().getEncoded()));
    }

    /** Writes the unencrypted PKCS#8 private key followed by the certificate chain, as PEMBasedSslContextFactory reads them */
    private static Path writePem(Path dir, String name, CertificateBundle bundle) throws Exception
    {
        StringBuilder content = new StringBuilder(pem("PRIVATE KEY", bundle.keyPair().getPrivate().getEncoded()));
        for (X509Certificate certificate : bundle.certificatePath())
            content.append(pem("CERTIFICATE", certificate.getEncoded()));
        Path file = Files.createTempFile(dir, name, ".pem");
        Files.writeString(file, content.toString());
        return file;
    }

    private static String pem(String type, byte[] der)
    {
        return "-----BEGIN " + type + "-----\n" +
               Base64.getMimeEncoder(64, "\n".getBytes(StandardCharsets.US_ASCII)).encodeToString(der) +
               "\n-----END " + type + "-----\n";
    }

    private String signatureScheme()
    {
        return "mldsa" + variant.substring("ML-DSA-".length());
    }

    /**
     * Internode-style options: the outbound keystore holds the client certificate.
     * Signature schemes go through the option on Java 19+, otherwise through BouncyCastle's system properties.
     */
    private ServerEncryptionOptions options(boolean jsseProvider, boolean signatureSchemes)
    {
        ServerEncryptionOptions.Builder builder = new ServerEncryptionOptions.Builder();
        builder.withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
               .withOutboundKeystore(clientKeystore.toString())
               .withOutboundKeystorePassword("cassandra")
               .withKeyStore(serverKeystore.toString())
               .withKeyStorePassword("cassandra")
               .withTrustStore(truststore.toString())
               .withTrustStorePassword("cassandra")
               .withStoreType("PKCS12")
               .withStoreProvider(BouncyCastleProvider.PROVIDER_NAME)
               .withRequireClientAuth(REQUIRED)
               .withAcceptedProtocols(List.of("TLSv1.3"));
        if (jsseProvider)
            builder.withJsseProvider(BouncyCastleJsseProvider.class.getName());
        if (signatureSchemes && TlsSignatureSchemes.isSupportedByJdk())
            builder.withSignatureSchemes(List.of(signatureScheme()));
        return builder.build();
    }

    @Test
    public void mutualTlsWithNetty() throws Exception
    {
        ServerEncryptionOptions options = options(true, true);
        // Includes the in-memory handshake check of both key stores
        SSLFactory.validateSslContext("ML-DSA internode", options, REQUIRED, true);

        SslContext server = SSLFactory.createNettySslContext(options, REQUIRED, ISslContextFactory.SocketType.SERVER);
        SslContext client = SSLFactory.createNettySslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT);
        try
        {
            SSLEngine serverEngine = server.newEngine(ByteBufAllocator.DEFAULT);
            SSLEngine clientEngine = client.newEngine(ByteBufAllocator.DEFAULT);
            SslHandshakeCheck.handshake(clientEngine, serverEngine);
            assertAuthenticatedWithMlDsa(serverEngine.getSession().getPeerCertificates(), CLIENT_IDENTITY);
            assertAuthenticatedWithMlDsa(clientEngine.getSession().getPeerCertificates(), SERVER_IDENTITY);
        }
        finally
        {
            ReferenceCountUtil.release(server);
            ReferenceCountUtil.release(client);
        }
    }

    @Test
    public void startupRejectsMlDsaPemKeyWithDefaultProviders()
    {
        // Earlier versions could not read ML-DSA PEM keys and failed startup; with no new option configured and the
        // check not enforced, an unusable ML-DSA key must still fail startup rather than start a node without TLS
        ServerEncryptionOptions options = new ServerEncryptionOptions.Builder()
                                          .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                          .withSslContextFactory(new ParameterizedClass(PEMBasedSslContextFactory.class.getName(), new HashMap<>()))
                                          .withKeyStore(serverPem.toString())
                                          .withTrustStore(trustPem.toString())
                                          .withRequireClientAuth(REQUIRED)
                                          .build();
        assertThatThrownBy(() -> SSLFactory.validateSslContext("ML-DSA internode PEM", options, REQUIRED, false))
        .isInstanceOf(IOException.class)
        .hasStackTraceContaining("handshake check");
    }

    @Test
    public void mutualTlsWithPemKeys() throws Exception
    {
        ServerEncryptionOptions.Builder builder = new ServerEncryptionOptions.Builder();
        builder.withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
               .withOutboundKeystore(clientPem.toString())
               .withSslContextFactory(new ParameterizedClass(PEMBasedSslContextFactory.class.getName(), new HashMap<>()))
               .withKeyStore(serverPem.toString())
               .withTrustStore(trustPem.toString())
               .withStoreProvider(BouncyCastleProvider.PROVIDER_NAME)
               .withRequireClientAuth(REQUIRED)
               .withAcceptedProtocols(List.of("TLSv1.3"))
               .withJsseProvider(BouncyCastleJsseProvider.class.getName());
        if (TlsSignatureSchemes.isSupportedByJdk())
            builder.withSignatureSchemes(List.of(signatureScheme()));
        ServerEncryptionOptions options = builder.build();

        SSLFactory.validateSslContext("ML-DSA internode PEM", options, REQUIRED, true);
        SslContext server = SSLFactory.createNettySslContext(options, REQUIRED, ISslContextFactory.SocketType.SERVER);
        SslContext client = SSLFactory.createNettySslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT);
        try
        {
            SSLEngine serverEngine = server.newEngine(ByteBufAllocator.DEFAULT);
            SSLEngine clientEngine = client.newEngine(ByteBufAllocator.DEFAULT);
            SslHandshakeCheck.handshake(clientEngine, serverEngine);
            assertAuthenticatedWithMlDsa(serverEngine.getSession().getPeerCertificates(), CLIENT_IDENTITY);
            assertAuthenticatedWithMlDsa(clientEngine.getSession().getPeerCertificates(), SERVER_IDENTITY);
        }
        finally
        {
            ReferenceCountUtil.release(server);
            ReferenceCountUtil.release(client);
        }
    }

    @Test
    public void mutualTlsWithJsse() throws Exception
    {
        EncryptionOptions.ClientEncryptionOptions options = clientOptions();
        // The JMX path: JSSE contexts used through sockets
        SSLFactory.validateJsseSslContext("ML-DSA JMX", options, true);

        SSLContext server = SSLFactory.createSSLContext(options, REQUIRED);
        SSLContext client = SSLFactory.createSSLContext(clientOptionsUsing(clientKeystore), REQUIRED);
        SSLEngine serverEngine = server.createSSLEngine();
        serverEngine.setNeedClientAuth(true);
        TlsSignatureSchemes.apply(serverEngine, options.getSignatureSchemes());
        SSLEngine clientEngine = client.createSSLEngine();
        TlsSignatureSchemes.apply(clientEngine, options.getSignatureSchemes());
        SslHandshakeCheck.handshake(clientEngine, serverEngine);
        assertAuthenticatedWithMlDsa(serverEngine.getSession().getPeerCertificates(), CLIENT_IDENTITY);
    }

    @Test
    public void nativeTransportWithServerOnlyCertificate() throws Exception
    {
        // Native transport keys are only server certificates, so are not checked as client certificates
        SSLFactory.validateSslContext("ML-DSA native transport", clientOptions(), REQUIRED, true);
    }

    @Test
    public void hybridKeyExchangeWithMlDsaAuthentication() throws Exception
    {
        assumeTrue("named_groups needs Java 20+", TlsNamedGroups.isSupportedByJdk());

        ServerEncryptionOptions options = new ServerEncryptionOptions.Builder(options(true, true))
                                          .withNamedGroups(List.of("X25519MLKEM768", "x25519"))
                                          .build();
        SSLFactory.validateSslContext("ML-DSA internode with ML-KEM", options, REQUIRED, true);
    }

    @Test
    public void startupRejectsMlDsaWithDefaultProviders()
    {
        // Neither the bundled OpenSSL nor the JDK can sign a handshake with ML-DSA, though they may load the key
        // store_provider is set, so the check fails startup without cassandra.tls.handshake_check_enforced
        ServerEncryptionOptions options = options(false, false);
        assertThatThrownBy(() -> SSLFactory.validateSslContext("ML-DSA internode", options, REQUIRED, false))
        .isInstanceOf(IOException.class)
        .hasStackTraceContaining("handshake check");

        try (WithProperties ignored = new WithProperties().set(DISABLE_TCACTIVE_OPENSSL, true))
        {
            ServerEncryptionOptions jdkOptions = options(false, false);
            assertThatThrownBy(() -> SSLFactory.validateSslContext("ML-DSA internode", jdkOptions, REQUIRED, false))
            .isInstanceOf(IOException.class)
            .hasStackTraceContaining("handshake check");
        }
    }

    @Test
    public void startupRejectsMlDsaWithoutSignatureSchemes()
    {
        assumeTrue("Before Java 19 the schemes are JVM-wide system properties", TlsSignatureSchemes.isSupportedByJdk());
        // BouncyCastle does not enable ML-DSA signature schemes by default
        ServerEncryptionOptions options = options(true, false);
        assertThatThrownBy(() -> SSLFactory.validateSslContext("ML-DSA internode", options, REQUIRED, false))
        .isInstanceOf(IOException.class)
        .hasStackTraceContaining("handshake check");
    }

    private EncryptionOptions.ClientEncryptionOptions clientOptions()
    {
        return clientOptionsUsing(serverKeystore);
    }

    private EncryptionOptions.ClientEncryptionOptions clientOptionsUsing(Path keystore)
    {
        EncryptionOptions.ClientEncryptionOptions.Builder builder = new EncryptionOptions.ClientEncryptionOptions.Builder();
        builder.withEnabled(true)
               .withKeyStore(keystore.toString())
               .withKeyStorePassword("cassandra")
               .withTrustStore(truststore.toString())
               .withTrustStorePassword("cassandra")
               .withStoreType("PKCS12")
               .withStoreProvider(BouncyCastleProvider.PROVIDER_NAME)
               .withRequireClientAuth(REQUIRED)
               .withAcceptedProtocols(List.of("TLSv1.3"))
               .withJsseProvider(BouncyCastleJsseProvider.class.getName());
        if (TlsSignatureSchemes.isSupportedByJdk())
            builder.withSignatureSchemes(List.of(signatureScheme()));
        return builder.build();
    }

    private void assertAuthenticatedWithMlDsa(Certificate[] peerCertificates, String expectedIdentity)
    {
        assertThat(((X509Certificate) peerCertificates[0]).getSigAlgName()).isEqualToIgnoringCase(variant);
        // What MutualTlsAuthenticator and MutualTlsInternodeAuthenticator extract with the SPIFFE validator
        SpiffeCertificateValidator validator = new SpiffeCertificateValidator();
        assertThat(validator.isValidCertificate(peerCertificates)).isTrue();
        assertThat(validator.identity(peerCertificates)).isEqualTo(expectedIdentity);
    }
}
