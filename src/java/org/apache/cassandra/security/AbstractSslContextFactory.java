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

import java.lang.reflect.Method;
import java.security.KeyStore;
import java.security.KeyStoreException;
import java.security.NoSuchProviderException;
import java.security.Provider;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.annotation.Nullable;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.EncryptionOptions;

import io.netty.handler.ssl.CipherSuiteFilter;
import io.netty.handler.ssl.ClientAuth;
import io.netty.handler.ssl.DelegatingSslContext;
import io.netty.handler.ssl.OpenSsl;
import io.netty.handler.ssl.OpenSslContextOption;
import io.netty.handler.ssl.SslContext;
import io.netty.handler.ssl.SslContextBuilder;
import io.netty.handler.ssl.SslProvider;
import io.netty.handler.ssl.util.InsecureTrustManagerFactory;
import io.netty.util.ReferenceCountUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.DISABLE_TCACTIVE_OPENSSL;
import static org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth.NOT_REQUIRED;
import static org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth.REQUIRED;

/**
 * Abstract class implementing {@code ISslContextFacotry} to provide most of the functionality that any
 * implementation might need. This does not assume any file-based credentials for keys/certs hence provide a good base
 * for any implementation that only need to customize the loading of keys/certs in a custom way.
 * <p>
 * {@code CAUTION:} While this is extremely useful abstraction, please be careful if you need to modify this class
 * given possible custom implementations out there!
 *
 * @see DefaultSslContextFactory
 */
abstract public class AbstractSslContextFactory implements ISslContextFactory
{
    private static final Logger logger = LoggerFactory.getLogger(AbstractSslContextFactory.class);

    /*
    This list is substituted in configurations that have explicitly specified the original "TLS" default,
    by extracting it from the default "TLS" SSL Context instance
     */
    static protected final List<String> TLS_PROTOCOL_SUBSTITUTION = SSLFactory.tlsInstanceProtocolSubstitution();

    protected boolean openSslIsAvailable;

    protected final Map<String, Object> parameters;
    protected final List<String> cipher_suites;
    protected final String protocol;
    protected final List<String> accepted_protocols;
    protected final List<String> named_groups;
    protected final String jsse_provider;
    protected final List<String> signature_schemes;
    protected final String store_provider;
    protected final String algorithm;
    protected final String store_type;
    protected final EncryptionOptions.ClientEncryptionOptions.ClientAuth clientAuth;
    protected final boolean require_endpoint_verification;
    /*
    ServerEncryptionOptions does not use the enabled flag at all instead using the existing
    internode_encryption option. So we force this protected and expose through isEnabled
    so users of ServerEncryptionOptions can't accidentally use this when they should use isEnabled
    Long term we need to refactor ClientEncryptionOptions and ServerEncryptionOptions to be separate
    classes so we can choose appropriate configuration for each.
    See CASSANDRA-15262 and CASSANDRA-15146
     */
    protected Boolean enabled;
    protected Boolean optional;

    /* For test only */
    protected AbstractSslContextFactory()
    {
        parameters = new HashMap<>();
        cipher_suites = null;
        protocol = null;
        accepted_protocols = null;
        named_groups = null;
        jsse_provider = null;
        signature_schemes = null;
        store_provider = null;
        algorithm = null;
        store_type = "JKS";
        clientAuth = NOT_REQUIRED;
        require_endpoint_verification = false;
        enabled = null;
        optional = null;
        deriveIfOpenSslAvailable();
    }

    protected AbstractSslContextFactory(Map<String, Object> parameters)
    {
        this.parameters = parameters;
        cipher_suites = getStringList("cipher_suites");
        protocol = getString("protocol");
        accepted_protocols = getStringList("accepted_protocols");
        named_groups = getStringList("named_groups");
        jsse_provider = Strings.emptyToNull(getString("jsse_provider"));
        signature_schemes = getStringList("signature_schemes");
        store_provider = Strings.emptyToNull(getString("store_provider"));
        algorithm = getString("algorithm");
        store_type = getString("store_type", "JKS");
        clientAuth = parameters.get("require_client_auth") == null ? NOT_REQUIRED : EncryptionOptions.ClientEncryptionOptions.ClientAuth.from(getString("require_client_auth"));
        require_endpoint_verification = getBoolean("require_endpoint_verification", false);
        enabled = getBoolean("enabled");
        optional = getBoolean("optional");
        deriveIfOpenSslAvailable();
    }

    /**
     * Dervies if {@code OpenSSL} is available. It allows in-jvm dtests to disable tcnative openssl support by
     * setting {@link  org.apache.cassandra.config.CassandraRelevantProperties#DISABLE_TCACTIVE_OPENSSL}
     * system property as {@code true}. Otherwise, it creates a circular reference that prevents the instance
     * class loader from being garbage collected.
     */
    protected void deriveIfOpenSslAvailable()
    {
        if (DISABLE_TCACTIVE_OPENSSL.getBoolean())
            openSslIsAvailable = false;
        else
            openSslIsAvailable = OpenSsl.isAvailable();
    }

    protected String getString(String key, String defaultValue)
    {
        return parameters.get(key) == null ? defaultValue : (String) parameters.get(key);
    }

    protected String getString(String key)
    {
        return (String) parameters.get(key);
    }

    protected List<String> getStringList(String key)
    {
        return (List<String>) parameters.get(key);
    }

    protected Boolean getBoolean(String key, boolean defaultValue)
    {
        return parameters.get(key) == null ? defaultValue : (Boolean) parameters.get(key);
    }

    protected Boolean getBoolean(String key)
    {
        return (Boolean) this.parameters.get(key);
    }

    @Override
    public SSLContext createJSSESslContext(boolean verifyPeerCertificate) throws SSLException
    {
        return createJSSESslContext(verifyPeerCertificate ? REQUIRED : NOT_REQUIRED);
    }

    @Override
    public SSLContext createJSSESslContext(EncryptionOptions.ClientEncryptionOptions.ClientAuth clientAuth) throws SSLException
    {
        TrustManager[] trustManagers = null;
        if (clientAuth != NOT_REQUIRED)
            trustManagers = buildTrustManagerFactory().getTrustManagers();

        KeyManagerFactory kmf = buildKeyManagerFactory();

        try
        {
            SSLContext ctx = JsseProviders.sslContext(getJsseProvider());
            ctx.init(kmf.getKeyManagers(), trustManagers, null);
            return ctx;
        }
        catch (Exception e)
        {
            throw new SSLException("Error creating/initializing the SSL Context", e);
        }
    }

    @Override
    public SslContext createNettySslContext(boolean verifyPeerCertificate, SocketType socketType,
                                            CipherSuiteFilter cipherFilter) throws SSLException
    {
        return createNettySslContext(verifyPeerCertificate ? REQUIRED : NOT_REQUIRED, socketType, cipherFilter);
    }

    @Override
    public SslContext createNettySslContext(EncryptionOptions.ClientEncryptionOptions.ClientAuth clientAuth, SocketType socketType,
                                            CipherSuiteFilter cipherFilter) throws SSLException
    {
        /*
            There is a case where the netty/openssl combo might not support using KeyManagerFactory. Specifically,
            I've seen this with the netty-tcnative dynamic openssl implementation. Using the netty-tcnative
            static-boringssl works fine with KeyManagerFactory. If we want to support all of the netty-tcnative
            options, we would need to fall back to passing in a file reference for both a x509 and PKCS#8 private
            key file in PEM format (see {@link SslContextBuilder#forServer(File, File, String)}). However, we are
            not supporting that now to keep the config/yaml API simple.
         */
        SslContextBuilder builder;
        if (socketType == SocketType.SERVER)
        {
            KeyManagerFactory kmf = buildKeyManagerFactory();
            builder = SslContextBuilder.forServer(kmf).clientAuth(toNettyClientAuth(this.clientAuth));
        }
        else
        {
            KeyManagerFactory kmf = buildOutboundKeyManagerFactory();
            builder = SslContextBuilder.forClient().keyManager(kmf);
        }

        if (clientAuth != NOT_REQUIRED)
            builder.trustManager(buildTrustManagerFactory());

        return build(builder, getSslProvider(), cipherFilter);
    }

    /**
     * Applies the provider, protocols, cipher suites, named groups and signature schemes to the builder.
     */
    private SslContext build(SslContextBuilder builder, SslProvider sslProvider, CipherSuiteFilter cipherFilter) throws SSLException
    {
        builder.sslProvider(sslProvider).protocols(getAcceptedProtocols());
        Provider jsseProvider = sslProvider == SslProvider.JDK ? getJsseProvider() : null;
        if (jsseProvider != null)
            builder.sslContextProvider(jsseProvider);

        // only set the cipher suites if the operator has explicity configured values for it; else, use the default
        // for each ssl implemention (jdk or openssl)
        if (cipher_suites != null && !cipher_suites.isEmpty())
            builder.ciphers(cipher_suites, cipherFilter);

        List<String> namedGroups = getNamedGroups();
        List<String> signatureSchemes = getSignatureSchemes();
        boolean hasNamedGroups = namedGroups != null && !namedGroups.isEmpty();
        boolean hasSignatureSchemes = signatureSchemes != null && !signatureSchemes.isEmpty();
        if (!hasNamedGroups && !hasSignatureSchemes)
            return builder.build();

        if (sslProvider == SslProvider.JDK)
        {
            TlsNamedGroups.validateForJdk(namedGroups, jsseProvider);
            TlsSignatureSchemes.validateForJdk(signatureSchemes);
            return new JsseParametersSslContext(builder.build(), namedGroups, signatureSchemes);
        }

        if (hasSignatureSchemes)
            throw new SSLException("signature_schemes requires the JDK TLS provider or a jsse_provider; " +
                                   "it cannot be applied to OpenSSL");

        // OpenSSL fails to build the context if a group is unsupported
        builder.option(OpenSslContextOption.GROUPS, namedGroups.toArray(new String[0]));
        return builder.build();
    }

    /**
     * Runs in-memory handshakes against peers that trust any certificate, to check that the TLS provider can
     * actually authenticate with this factory's key material: e.g. a provider may load an ML-DSA key but not
     * be able to sign a handshake with it. The server key is always checked. With {@code outbound}, the outbound
     * key is also checked as a client certificate presented to the server key, the only roles each key has.
     * <p>
     * Skipped for subclasses that build their own contexts, which this check cannot reproduce.
     */
    @Override
    public void checkHandshake(boolean jsse, boolean outbound) throws SSLException
    {
        if (overridesContextCreation())
        {
            logger.info("Skipping the TLS handshake check: {} builds its own SSL contexts", getClass().getName());
            return;
        }

        SslProvider sslProvider = jsse ? SslProvider.JDK : getSslProvider();
        KeyManagerFactory inbound = buildKeyManagerFactory();
        check("server key material", sslProvider,
              SslContextBuilder.forServer(inbound),
              SslContextBuilder.forClient().trustManager(InsecureTrustManagerFactory.INSTANCE));

        if (!jsse && outbound && hasOutboundKeystore())
        {
            check("outbound key material as a client certificate", sslProvider,
                  SslContextBuilder.forServer(inbound).clientAuth(ClientAuth.REQUIRE)
                                   .trustManager(InsecureTrustManagerFactory.INSTANCE),
                  SslContextBuilder.forClient().keyManager(buildOutboundKeyManagerFactory())
                                   .trustManager(InsecureTrustManagerFactory.INSTANCE));
        }
    }

    private void check(String description, SslProvider sslProvider, SslContextBuilder server, SslContextBuilder client) throws SSLException
    {
        CipherSuiteFilter filter = SSLFactory.LoggingCipherSuiteFilter.QUIET_FILTER;
        SslContext clientContext = build(client, sslProvider, filter);
        SslContext serverContext;
        try
        {
            serverContext = build(server, sslProvider, filter);
        }
        catch (SSLException | RuntimeException e)
        {
            ReferenceCountUtil.release(clientContext);
            throw e;
        }
        SslHandshakeCheck.check(description, clientContext, serverContext);
    }

    @Override
    public boolean handshakeCheckRequired()
    {
        return (named_groups != null && !named_groups.isEmpty())
               || (signature_schemes != null && !signature_schemes.isEmpty())
               || jsse_provider != null
               || store_provider != null;
    }

    private boolean overridesContextCreation()
    {
        for (Class<?> c = getClass(); c != AbstractSslContextFactory.class; c = c.getSuperclass())
        {
            for (Method method : c.getDeclaredMethods())
            {
                if (method.getName().equals("createNettySslContext") || method.getName().equals("createJSSESslContext"))
                    return true;
            }
        }
        return false;
    }

    /**
     * Applies the named groups and signature schemes to every engine created by a JDK-provider context, which
     * Netty's builder cannot configure. JDK contexts are not reference counted, so wrapping does not affect
     * releasing them.
     */
    private static final class JsseParametersSslContext extends DelegatingSslContext
    {
        private final List<String> namedGroups;
        private final List<String> signatureSchemes;

        JsseParametersSslContext(SslContext ctx, List<String> namedGroups, List<String> signatureSchemes)
        {
            super(ctx);
            this.namedGroups = namedGroups;
            this.signatureSchemes = signatureSchemes;
        }

        @Override
        protected void initEngine(SSLEngine engine)
        {
            try
            {
                TlsNamedGroups.apply(engine, namedGroups);
                TlsSignatureSchemes.apply(engine, signatureSchemes);
            }
            catch (SSLException e)
            {
                // Not expected: the groups were validated when this context was built
                throw new IllegalStateException(e);
            }
        }
    }

    /**
     * Combine the pre-4.0 protocol field with the accepted_protocols list, substituting a list of
     * explicit protocols for the previous catchall default of "TLS"
     *
     * @return array of protocol names suitable for passing to SslContextBuilder.protocols, or null if the default
     */
    @Override
    public List<String> getAcceptedProtocols()
    {
        if (accepted_protocols == null)
        {
            if (protocol == null)
            {
                return null;
            }
            // TLS is accepted by SSLContext.getInstance as a shorthand for give me an engine that
            // can speak some TLS protocols.  It is not supported by SSLEngine.setAcceptedProtocols
            // so substitute if the user hasn't provided an accepted protocol configuration
            else if (protocol.equalsIgnoreCase("TLS"))
            {
                return TLS_PROTOCOL_SUBSTITUTION;
            }
            else // the user was trying to limit to a single specific protocol, so try that
            {
                return ImmutableList.of(protocol);
            }
        }

        if (protocol != null && !protocol.equalsIgnoreCase("TLS") &&
            accepted_protocols.stream().noneMatch(ap -> ap.equalsIgnoreCase(protocol)))
        {
            // If the user provided a non-generic default protocol, append it to accepted_protocols - they wanted
            // it after all.
            return ImmutableList.<String>builder().addAll(accepted_protocols).add(protocol).build();
        }
        else
        {
            return accepted_protocols;
        }
    }

    @Override
    public List<String> getCipherSuites()
    {
        return cipher_suites;
    }

    @Override
    public List<String> getNamedGroups()
    {
        return named_groups;
    }

    @Override
    public List<String> getSignatureSchemes()
    {
        return signature_schemes;
    }

    /**
     * Returns {@link SslProvider} to be used to build Netty's SslContext.
     *
     * @return appropriate SslProvider
     */
    protected SslProvider getSslProvider()
    {
        if (jsse_provider != null)
            return SslProvider.JDK;
        return openSslIsAvailable ? SslProvider.OPENSSL : SslProvider.JDK;
    }

    /**
     * Creates a key store of the given type, loaded by the configured {@code store_provider} if any. Naming a provider
     * makes key objects come from it, e.g. BouncyCastle ML-DSA keys for BouncyCastle's JSSE provider on a JDK that
     * would otherwise load its own ML-DSA key type.
     */
    protected KeyStore newKeyStore(String type) throws KeyStoreException, NoSuchProviderException
    {
        return store_provider == null ? KeyStore.getInstance(type) : KeyStore.getInstance(type, store_provider);
    }

    /**
     * @return the configured {@code jsse_provider}, or null to use the JDK's default provider
     */
    @Nullable
    protected Provider getJsseProvider() throws SSLException
    {
        return JsseProviders.get(jsse_provider);
    }

    abstract protected KeyManagerFactory buildKeyManagerFactory() throws SSLException;

    abstract protected TrustManagerFactory buildTrustManagerFactory() throws SSLException;

    /**
     * Create a {@code KeyManagerFactory} for outbound connections.
     * It provides a seperate keystore for internode mTLS outbound connections.
     * @return {@code KeyManagerFactory}
     * @throws SSLException
     */
    abstract protected KeyManagerFactory buildOutboundKeyManagerFactory() throws SSLException;

    private ClientAuth toNettyClientAuth(EncryptionOptions.ClientEncryptionOptions.ClientAuth clientAuth)
    {
        switch (clientAuth)
        {
            case REQUIRED:
                return ClientAuth.REQUIRE;
            case NOT_REQUIRED:
                return ClientAuth.NONE;
            case OPTIONAL:
                return ClientAuth.OPTIONAL;
            default:
                throw new RuntimeException("Unsupported client auth " + clientAuth);
        }
    }
}
