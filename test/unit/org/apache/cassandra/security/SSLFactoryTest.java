/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.security;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchAlgorithmException;
import java.security.cert.Certificate;
import java.security.cert.CertificateException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Supplier;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.X509KeyManager;

import org.apache.commons.io.FileUtils;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ServerEncryptionOptions.Builder;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.transport.TlsTestUtils;

import io.netty.handler.ssl.CipherSuiteFilter;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.OpenSslClientContext;
import io.netty.handler.ssl.OpenSslServerContext;
import io.netty.handler.ssl.OpenSslSessionContext;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.util.SelfSignedCertificate;

import static org.apache.cassandra.config.CassandraRelevantProperties.TLS_HANDSHAKE_CHECK_ENFORCED;
import static org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth.NOT_REQUIRED;
import static org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth.REQUIRED;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assume.assumeTrue;

public class SSLFactoryTest
{
    static final SelfSignedCertificate ssc;

    static
    {
        DatabaseDescriptor.daemonInitialization();
        try
        {
            ssc = new SelfSignedCertificate();
        }
        catch (CertificateException e)
        {
            throw new RuntimeException("failed to create test certs");
        }
    }

    private ServerEncryptionOptions encryptionOptions;

    @Before
    public void setup()
    {
        SSLFactory.clearSslContextCache();
        encryptionOptions = new Builder().withTrustStore(TlsTestUtils.SERVER_TRUSTSTORE_PATH)
                                         .withTrustStorePassword(TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD)
                                         .withRequireClientAuth(NOT_REQUIRED)
                                         .withCipherSuites("TLS_RSA_WITH_AES_128_CBC_SHA")
                                         .withSslContextFactory(new ParameterizedClass(TestFileBasedSSLContextFactory.class.getName(),
                                                                                       new HashMap<>()))
                                         .build();
    }

    private Builder addKeystoreOptions(ServerEncryptionOptions options)
    {
        EncryptionOptions.ServerEncryptionOptions.Builder builder = new EncryptionOptions.ServerEncryptionOptions.Builder(options);

        builder.withOutboundKeystorePassword(TlsTestUtils.SERVER_OUTBOUND_KEYSTORE_PASSWORD)
               .withOutboundKeystore(TlsTestUtils.SERVER_OUTBOUND_KEYSTORE_PATH)
               .withKeyStorePassword(TlsTestUtils.SERVER_KEYSTORE_PASSWORD)
               .withKeyStore(TlsTestUtils.SERVER_KEYSTORE_PATH);

        return builder;
    }

    private Builder addPEMKeystoreOptions(ServerEncryptionOptions options)
    {
        ParameterizedClass sslContextFactoryClass = new ParameterizedClass("org.apache.cassandra.security.PEMBasedSslContextFactory",
                                                                           new HashMap<>());
        EncryptionOptions.ServerEncryptionOptions.Builder builder = new EncryptionOptions.ServerEncryptionOptions.Builder(options);

        builder.withOutboundKeystore(TlsTestUtils.SERVER_KEYSTORE_PATH_PEM)
               .withOutboundKeystorePassword(TlsTestUtils.SERVER_KEYSTORE_PASSWORD)
               .withSslContextFactory(sslContextFactoryClass)
               .withKeyStore(TlsTestUtils.SERVER_KEYSTORE_PATH_PEM)
               .withKeyStorePassword(TlsTestUtils.SERVER_KEYSTORE_PASSWORD)
               .withTrustStore(TlsTestUtils.SERVER_TRUSTSTORE_PEM_PATH);

        return builder;
    }

    @Test
    public void testSslContextReload_HappyPath() throws IOException, InterruptedException
    {
        try
        {
            Builder optionsBuilder = addKeystoreOptions(encryptionOptions)
                                     .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all);
            ServerEncryptionOptions options = optionsBuilder.build();
            ServerEncryptionOptions legacyOptions = optionsBuilder
                                                    .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                                    .withOptional(false)
                                                    .build();
            options.sslContextFactoryInstance.initHotReloading();
            legacyOptions.sslContextFactoryInstance.initHotReloading();

            SslContext oldCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");
            SslContext oldLegacyCtx = SSLFactory.getOrCreateSslContext(legacyOptions, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test legacy");
            File keystoreFile = new File(options.keystore);

            SSLFactory.checkCertFilesForHotReloading();

            keystoreFile.trySetLastModified(System.currentTimeMillis() + 15000);

            SSLFactory.checkCertFilesForHotReloading();
            SslContext newCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");
            SslContext newLegacyCtx = SSLFactory.getOrCreateSslContext(legacyOptions, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test legacy");

            Assert.assertNotSame(oldCtx, newCtx);
            Assert.assertNotSame(oldLegacyCtx, newLegacyCtx);
        }
        catch (Exception e)
        {
            throw e;
        }
        finally
        {
            DatabaseDescriptor.loadConfig();
        }
    }

    @Test
    public void testServerSocketShouldUseKeystore() throws IOException, CertificateException, KeyStoreException, NoSuchAlgorithmException, NoSuchFieldException, IllegalAccessException, ClassNotFoundException, NoSuchMethodException, InvocationTargetException
    {
        ServerEncryptionOptions options = addKeystoreOptions(encryptionOptions)
                                          .withOutboundKeystore("dummyKeystore")
                                          .withOutboundKeystorePassword("dummyPassword")
                                          .build();

        // Server socket type should create a keystore with keystore & keystore password
        final OpenSslServerContext context = (OpenSslServerContext) SSLFactory.createNettySslContext(options, REQUIRED, ISslContextFactory.SocketType.SERVER);
        assertNotNull(context);

        // Verify if right certificate is loaded into SslContext
        final Certificate loadedCertificate = getCertificateLoadedInSslContext(context.sessionContext());
        final Certificate certificate = getCertificates(TlsTestUtils.SERVER_KEYSTORE_PATH, TlsTestUtils.SERVER_KEYSTORE_PASSWORD);
        assertEquals(loadedCertificate, certificate);
    }

    @Test
    public void testClientSocketShouldUseOutboundKeystore() throws IOException, CertificateException, KeyStoreException, NoSuchAlgorithmException, NoSuchFieldException, ClassNotFoundException, InvocationTargetException, IllegalAccessException, NoSuchMethodException
    {
        ServerEncryptionOptions options = addKeystoreOptions(encryptionOptions)
                                          .withKeyStore("dummyKeystore")
                                          .withKeyStorePassword("dummyPassword")
                                          .build();

        // Client socket type should create a keystore with outbound Keystore & outbound password
        final OpenSslClientContext context = (OpenSslClientContext) SSLFactory.createNettySslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT);
        assertNotNull(context);

        // Verify if right certificate is loaded into SslContext
        final Certificate loadedCertificate = getCertificateLoadedInSslContext(context.sessionContext());
        final Certificate certificate = getCertificates(TlsTestUtils.SERVER_OUTBOUND_KEYSTORE_PATH, TlsTestUtils.SERVER_OUTBOUND_KEYSTORE_PASSWORD);
        assertEquals(loadedCertificate, certificate);
    }

    @Test
    public void testPEMSslContextReload_HappyPath() throws IOException
    {
        try
        {
            Builder optionsBuilder = addPEMKeystoreOptions(encryptionOptions);
            ServerEncryptionOptions options = optionsBuilder.withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.dc)
                                                            .build();
            // emulate InboundSockets and share the cert but with different options, no extra hot reloading init
            ServerEncryptionOptions legacyOptions = optionsBuilder
                                                    .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                                    .withOptional(false)
                                                    .build();
            options.sslContextFactoryInstance.initHotReloading();
            legacyOptions.sslContextFactoryInstance.initHotReloading();

            SslContext oldCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");
            SslContext oldLegacyCtx = SSLFactory.getOrCreateSslContext(legacyOptions, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test legacy");
            File keystoreFile = new File(options.keystore);

            SSLFactory.checkCertFilesForHotReloading();

            keystoreFile.trySetLastModified(System.currentTimeMillis() + 15000);

            SSLFactory.checkCertFilesForHotReloading();
            SslContext newCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");
            SslContext newLegacyCtx = SSLFactory.getOrCreateSslContext(legacyOptions, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test legacy");

            Assert.assertNotSame(oldCtx, newCtx);
            Assert.assertNotSame(oldLegacyCtx, newLegacyCtx);
        }
        catch (Exception e)
        {
            throw e;
        }
        finally
        {
            DatabaseDescriptor.loadConfig();
        }
    }

    @Test(expected = IOException.class)
    public void testSslFactorySslInit_BadPassword_ThrowsException() throws IOException
    {
        ServerEncryptionOptions options = addKeystoreOptions(encryptionOptions)
                                          .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                          .withKeyStorePassword("bad password")
                                          .build();

        SSLFactory.validateSslContext("testSslFactorySslInit_BadPassword_ThrowsException", options, NOT_REQUIRED, true);
    }

    @Test
    public void testSslFactoryHotReload_BadPassword_DoesNotClearExistingSslContext() throws IOException
    {
        try
        {
            Builder optionsBuilder = addKeystoreOptions(encryptionOptions);
            ServerEncryptionOptions options = optionsBuilder.build();
            // emulate InboundSockets and share the cert but with different options, no extra hot reloading init
            ServerEncryptionOptions legacyOptions = optionsBuilder
                                                    .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                                    .withOptional(false)
                                                    .build();

            File testKeystoreFile = new File(options.keystore + ".test");
            FileUtils.copyFile(new File(options.keystore).toJavaIOFile(), testKeystoreFile.toJavaIOFile());
            options = new Builder(options).withKeyStore(testKeystoreFile.path()).build();

            SSLFactory.initHotReloading(options, options, true);  // deliberately not initializing with legacyOptions to match InboundSockets.addBindings

            SslContext oldCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");
            SslContext oldLegacyCtx = SSLFactory.getOrCreateSslContext(legacyOptions, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test legacy");

            changeKeystorePassword(options.keystore, options.keystore_password, "bad password");

            SSLFactory.checkCertFilesForHotReloading();
            SslContext newCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");
            SslContext newLegacyCtx = SSLFactory.getOrCreateSslContext(legacyOptions, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test legacy");

            Assert.assertSame(oldCtx, newCtx);
            Assert.assertSame(oldLegacyCtx, newLegacyCtx);
        }
        finally
        {
            DatabaseDescriptor.loadConfig();
        }
    }

    @Test
    public void testSslFactoryHotReload_CorruptOrNonExistentFile_DoesNotClearExistingSslContext() throws IOException
    {
        try
        {
            Builder optionsBuilder = addKeystoreOptions(encryptionOptions);
            ServerEncryptionOptions options = optionsBuilder.build();

            File testKeystoreFile = new File(options.keystore + ".test");
            FileUtils.copyFile(new File(options.keystore).toJavaIOFile(), testKeystoreFile.toJavaIOFile());
            options = optionsBuilder.withKeyStore(testKeystoreFile.path()).build();


            SSLFactory.initHotReloading(options, options, true);
            SslContext oldCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");
            SSLFactory.checkCertFilesForHotReloading();

            testKeystoreFile.trySetLastModified(System.currentTimeMillis() + 15000);
            FileUtils.forceDelete(testKeystoreFile.toJavaIOFile());

            SSLFactory.checkCertFilesForHotReloading();
            SslContext newCtx = SSLFactory.getOrCreateSslContext(options, REQUIRED, ISslContextFactory.SocketType.CLIENT, "test");

            Assert.assertSame(oldCtx, newCtx);
        }
        catch (Exception e)
        {
            throw e;
        }
        finally
        {
            DatabaseDescriptor.loadConfig();
            FileUtils.deleteQuietly(new File(encryptionOptions.keystore + ".test").toJavaIOFile());
        }
    }

    @Test
    public void getSslContext_ParamChanges() throws IOException
    {
        Builder optionsBuilder = addKeystoreOptions(encryptionOptions);
        ServerEncryptionOptions options = optionsBuilder
                                          .withCipherSuites("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
                                          .build();

        SslContext ctx1 = SSLFactory.getOrCreateSslContext(options, REQUIRED,
                                                           ISslContextFactory.SocketType.SERVER, "test");

        Assert.assertTrue(ctx1.isServer());
        Assert.assertEquals(ctx1.cipherSuites(), options.cipher_suites);

        options = optionsBuilder.withCipherSuites("TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256").build();

        SslContext ctx2 = SSLFactory.getOrCreateSslContext(options, REQUIRED,
                                                           ISslContextFactory.SocketType.CLIENT, "test");

        Assert.assertTrue(ctx2.isClient());
        Assert.assertEquals(ctx2.cipherSuites(), options.cipher_suites);
    }

    @Test
    public void testCacheKeyEqualityForCustomSslContextFactory()
    {

        Map<String, String> parameters1 = new HashMap<>();
        parameters1.put("key1", "value1");
        parameters1.put("key2", "value2");
        EncryptionOptions.ClientEncryptionOptions encryptionOptions1 =
        new EncryptionOptions.ClientEncryptionOptions.Builder()
        .withSslContextFactory(new ParameterizedClass(DummySslContextFactoryImpl.class.getName(), parameters1))
        .withProtocol("TLSv1.1")
        .withRequireClientAuth(REQUIRED)
        .withRequireEndpointVerification(false)
        .build();

        SSLFactory.CacheKey cacheKey1 = new SSLFactory.CacheKey(encryptionOptions1, ISslContextFactory.SocketType.SERVER, "test"
        );

        Map<String, String> parameters2 = new HashMap<>();
        parameters2.put("key1", "value1");
        parameters2.put("key2", "value2");
        EncryptionOptions.ClientEncryptionOptions encryptionOptions2 =
        new EncryptionOptions.ClientEncryptionOptions.Builder()
        .withSslContextFactory(new ParameterizedClass(DummySslContextFactoryImpl.class.getName(), parameters2))
        .withProtocol("TLSv1.1")
        .withRequireClientAuth(REQUIRED)
        .withRequireEndpointVerification(false)
        .build();

        SSLFactory.CacheKey cacheKey2 = new SSLFactory.CacheKey(encryptionOptions2, ISslContextFactory.SocketType.SERVER, "test"
        );

        Assert.assertEquals(cacheKey1, cacheKey2);
    }

    @Test
    public void testCacheKeyInequalityForCustomSslContextFactory()
    {

        Map<String, String> parameters1 = new HashMap<>();
        parameters1.put("key1", "value11");
        parameters1.put("key2", "value12");
        EncryptionOptions.ClientEncryptionOptions encryptionOptions1 =
        new EncryptionOptions.ClientEncryptionOptions.Builder()
        .withSslContextFactory(new ParameterizedClass(DummySslContextFactoryImpl.class.getName(), parameters1))
        .withProtocol("TLSv1.1")
        .build();

        SSLFactory.CacheKey cacheKey1 = new SSLFactory.CacheKey(encryptionOptions1, ISslContextFactory.SocketType.SERVER, "test"
        );

        Map<String, String> parameters2 = new HashMap<>();
        parameters2.put("key1", "value21");
        parameters2.put("key2", "value22");
        EncryptionOptions.ClientEncryptionOptions encryptionOptions2 =
        new EncryptionOptions.ClientEncryptionOptions.Builder()
        .withSslContextFactory(new ParameterizedClass(DummySslContextFactoryImpl.class.getName(), parameters2))
        .withProtocol("TLSv1.1")
        .build();

        SSLFactory.CacheKey cacheKey2 = new SSLFactory.CacheKey(encryptionOptions2, ISslContextFactory.SocketType.SERVER, "test"
        );

        Assert.assertNotEquals(cacheKey1, cacheKey2);
    }

    public static class TestFileBasedSSLContextFactory extends FileBasedSslContextFactory
    {
        public TestFileBasedSSLContextFactory(Map<String, Object> parameters)
        {
            super(parameters);
        }
    }

    private static Certificate getCertificates(final String filename, final String password) throws KeyStoreException, IOException, CertificateException, NoSuchAlgorithmException
    {
        FileInputStream is = new FileInputStream(filename);
        KeyStore keystore = KeyStore.getInstance(KeyStore.getDefaultType());
        char[] passwd = password.toCharArray();
        keystore.load(is, passwd);
        return keystore.getCertificate("cassandra_ssl_test");
    }

    private static Certificate getCertificateLoadedInSslContext(final OpenSslSessionContext session)
    throws ClassNotFoundException, InvocationTargetException, IllegalAccessException, NoSuchMethodException, NoSuchFieldException
    {
        Field providerField = OpenSslSessionContext.class.getDeclaredField("provider");
        providerField.setAccessible(true);

        Class<?> keyMaterialProvider = Class.forName("io.netty.handler.ssl.OpenSslKeyMaterialProvider");
        Object provider = keyMaterialProvider.cast(providerField.get(session));

        Method keyManager = provider.getClass().getDeclaredMethod("keyManager");
        keyManager.setAccessible(true);
        X509KeyManager keyManager1 = (X509KeyManager) keyManager.invoke(provider);
        final Certificate[] certificates = keyManager1.getCertificateChain("cassandra_ssl_test");
        return certificates[0];
    }

    void changeKeystorePassword(String filename, String currentPassword, String newPassword)
    {
        try
        {
            KeyStore keystore = KeyStore.getInstance(KeyStore.getDefaultType());
            char[] loadPasswd = currentPassword.toCharArray();
            char[] storePasswd = newPassword.toCharArray();
            try (FileInputStream is = new FileInputStream(filename))
            {
                keystore.load(is, loadPasswd);
            }
            try (FileOutputStream os = new FileOutputStream(filename))
            {
                keystore.store(os, storePasswd);
            }
        }
        catch (Throwable tr)
        {
            throw new RuntimeException(tr);
        }
    }

    private static EncryptionOptions.ClientEncryptionOptions.Builder jmxOptions()
    {
        return (EncryptionOptions.ClientEncryptionOptions.Builder) new EncryptionOptions.ClientEncryptionOptions.Builder()
                                                                   .withEnabled(true)
                                                                   .withKeyStore(TlsTestUtils.SERVER_KEYSTORE_PATH)
                                                                   .withKeyStorePassword(TlsTestUtils.SERVER_KEYSTORE_PASSWORD)
                                                                   .withTrustStore(TlsTestUtils.SERVER_TRUSTSTORE_PATH)
                                                                   .withTrustStorePassword(TlsTestUtils.SERVER_TRUSTSTORE_PASSWORD)
                                                                   .withRequireClientAuth(REQUIRED);
    }

    @Test
    public void validateJsseSslContext_HappyPath() throws IOException
    {
        SSLFactory.validateJsseSslContext("jmx", jmxOptions().withAcceptedProtocols(List.of("TLSv1.3")).build(), true);
    }

    @Test(expected = IOException.class)
    public void validateJsseSslContext_UnsupportedProtocol() throws IOException
    {
        SSLFactory.validateJsseSslContext("jmx", jmxOptions().withAcceptedProtocols(List.of("TLSv9")).build(), false);
    }

    @Test(expected = IOException.class)
    public void validateJsseSslContext_UnsupportedCipherSuite() throws IOException
    {
        SSLFactory.validateJsseSslContext("jmx", jmxOptions().withCipherSuites("TLS_NOT_A_REAL_CIPHER").build(), false);
    }

    @Test(expected = IOException.class)
    public void validateJsseSslContext_BadKeystorePassword() throws IOException
    {
        SSLFactory.validateJsseSslContext("jmx", jmxOptions().withKeyStorePassword("bad").build(), false);
    }

    @Test
    public void validateJsseSslContext_SkipsDisabledOptions() throws IOException
    {
        SSLFactory.validateJsseSslContext("jmx", jmxOptions().withEnabled(false).withOptional(false).withKeyStorePassword("bad").build(), false);
    }

    @Test
    public void testJsseSslContextReload_HappyPath() throws IOException
    {
        File keystoreCopy = new File(TlsTestUtils.SERVER_KEYSTORE_PATH + ".jsse.test");
        FileUtils.copyFile(new File(TlsTestUtils.SERVER_KEYSTORE_PATH).toJavaIOFile(), keystoreCopy.toJavaIOFile());
        try
        {
            SSLFactory.initHotReloading(encryptionOptions, encryptionOptions, true);
            EncryptionOptions.ClientEncryptionOptions options = jmxOptions().withKeyStore(keystoreCopy.path()).build();
            Supplier<SSLContext> context = SSLFactory.getHotReloadableJsseSslContext(options, "jmx");
            SSLContext initial = context.get();

            SSLFactory.checkCertFilesForHotReloading();
            Assert.assertSame(initial, context.get());

            keystoreCopy.trySetLastModified(System.currentTimeMillis() + 15000);
            SSLFactory.checkCertFilesForHotReloading();
            SSLContext reloaded = context.get();
            Assert.assertNotSame(initial, reloaded);

            SSLFactory.forceCheckCertFiles();
            Assert.assertNotSame(reloaded, context.get());
        }
        finally
        {
            SSLFactory.clearHotReloadableJsseSslContexts();
            keystoreCopy.tryDelete();
            DatabaseDescriptor.loadConfig();
        }
    }

    @Test
    public void testJsseSslContextReload_BadPassword_KeepsExistingContext() throws Exception
    {
        File keystoreCopy = new File(TlsTestUtils.SERVER_KEYSTORE_PATH + ".jsse.test");
        FileUtils.copyFile(new File(TlsTestUtils.SERVER_KEYSTORE_PATH).toJavaIOFile(), keystoreCopy.toJavaIOFile());
        try
        {
            SSLFactory.initHotReloading(encryptionOptions, encryptionOptions, true);
            EncryptionOptions.ClientEncryptionOptions options = jmxOptions().withKeyStore(keystoreCopy.path()).build();
            Supplier<SSLContext> context = SSLFactory.getHotReloadableJsseSslContext(options, "jmx");
            SSLContext initial = context.get();

            changeKeystorePassword(keystoreCopy.path(), TlsTestUtils.SERVER_KEYSTORE_PASSWORD, "bad password");
            keystoreCopy.trySetLastModified(System.currentTimeMillis() + 15000);
            SSLFactory.checkCertFilesForHotReloading();

            Assert.assertSame(initial, context.get());
        }
        finally
        {
            SSLFactory.clearHotReloadableJsseSslContexts();
            keystoreCopy.tryDelete();
            DatabaseDescriptor.loadConfig();
        }
    }

    @Test
    public void handshakeCheckRejectsKeyUnusableWithCipherSuitesWhenEnforced()
    {
        // The test keystores hold RSA keys, which no ECDSA cipher suite can use
        ServerEncryptionOptions options = addKeystoreOptions(encryptionOptions)
                                          .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                          .withAcceptedProtocols(List.of("TLSv1.2"))
                                          .withCipherSuites("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
                                          .build();
        EncryptionOptions.ClientEncryptionOptions jmx = jmxOptions().withAcceptedProtocols(List.of("TLSv1.2"))
                                                                    .withCipherSuites("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
                                                                    .build();
        try (WithProperties ignored = new WithProperties().set(TLS_HANDSHAKE_CHECK_ENFORCED, true))
        {
            assertThatThrownBy(() -> SSLFactory.validateSslContext("test", options, REQUIRED, false))
            .isInstanceOf(IOException.class)
            .hasStackTraceContaining("TLS handshake check of the server key material failed");

            assertThatThrownBy(() -> SSLFactory.validateJsseSslContext("jmx", jmx, false))
            .isInstanceOf(IOException.class)
            .hasStackTraceContaining("TLS handshake check of the server key material failed");
        }
    }

    @Test
    public void handshakeCheckAcceptsUsableKeyMaterial() throws IOException
    {
        ServerEncryptionOptions options = addKeystoreOptions(encryptionOptions)
                                          .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                          .withOutboundKeystore(TlsTestUtils.SERVER_OUTBOUND_KEYSTORE_PATH)
                                          .withOutboundKeystorePassword(TlsTestUtils.SERVER_OUTBOUND_KEYSTORE_PASSWORD)
                                          .build();
        options.sslContextFactoryInstance.checkHandshake(false, true);
        jmxOptions().build().sslContextFactoryInstance.checkHandshake(true, false);
    }

    @Test
    public void handshakeCheckFailureOnlyLoggedByDefault() throws IOException
    {
        // Existing configurations must keep starting unless the operator opts in to enforcement
        ServerEncryptionOptions options = addKeystoreOptions(encryptionOptions)
                                          .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                          .withAcceptedProtocols(List.of("TLSv1.2"))
                                          .withCipherSuites("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
                                          .build();
        SSLFactory.validateSslContext("test", options, REQUIRED, false);
        SSLFactory.validateJsseSslContext("jmx", jmxOptions().withAcceptedProtocols(List.of("TLSv1.2"))
                                                             .withCipherSuites("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
                                                             .build(), false);
    }

    @Test
    public void handshakeCheckFailureFailsWhenOptionsUseNamedGroups()
    {
        // named_groups is new, so no existing configuration needs a failed check to only be logged
        assumeTrue("needs a TLS provider supporting named_groups", OpenSsl.isAvailable() || TlsNamedGroups.isSupportedByJdk());
        ServerEncryptionOptions options = addKeystoreOptions(encryptionOptions)
                                          .withInternodeEncryption(ServerEncryptionOptions.InternodeEncryption.all)
                                          .withAcceptedProtocols(List.of("TLSv1.2"))
                                          .withCipherSuites("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256")
                                          .withNamedGroups(List.of("x25519"))
                                          .build();
        assertThatThrownBy(() -> SSLFactory.validateSslContext("test", options, REQUIRED, false))
        .isInstanceOf(IOException.class)
        .hasStackTraceContaining("TLS handshake check of the server key material failed");
    }

    @Test
    public void handshakeCheckSkippedForFactoriesBuildingTheirOwnContexts() throws IOException
    {
        // Unusable with its own key material, but the factory may build contexts differently
        Map<String, Object> config = new HashMap<>();
        config.put("keystore", TlsTestUtils.SERVER_KEYSTORE_PATH);
        config.put("keystore_password", TlsTestUtils.SERVER_KEYSTORE_PASSWORD);
        config.put("accepted_protocols", List.of("TLSv1.2"));
        config.put("cipher_suites", List.of("TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"));
        new OwnContextsSslContextFactory(config).checkHandshake(false, true);
    }

    public static class OwnContextsSslContextFactory extends FileBasedSslContextFactory
    {
        public OwnContextsSslContextFactory(Map<String, Object> parameters)
        {
            super(parameters);
        }

        @Override
        public SslContext createNettySslContext(EncryptionOptions.ClientEncryptionOptions.ClientAuth clientAuth, ISslContextFactory.SocketType socketType,
                                                CipherSuiteFilter cipherFilter) throws SSLException
        {
            return super.createNettySslContext(clientAuth, socketType, cipherFilter);
        }
    }
}
