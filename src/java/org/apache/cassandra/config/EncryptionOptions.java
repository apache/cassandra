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
package org.apache.cassandra.config;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Locator;
import org.apache.cassandra.security.DisableSslContextFactory;
import org.apache.cassandra.security.ISslContextFactory;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

/**
 * This holds various options used for enabling SSL/TLS encryption.
 * Examples of such options are: supported cipher-suites, ssl protocol with version, accepted protocols, end-point
 * verification, require client-auth/cert etc.
 */
public abstract class EncryptionOptions<T extends EncryptionOptions<T>>
{
    public enum TlsEncryptionPolicy
    {
        UNENCRYPTED("unencrypted"),
        OPTIONAL("optionally encrypted"),
        ENCRYPTED("encrypted");

        private final String description;

        TlsEncryptionPolicy(String description)
        {
            this.description = description;
        }

        public String description()
        {
            return description;
        }
    }

    public enum ConfigKey
    {
        KEYSTORE("keystore"),
        KEYSTORE_PASSWORD("keystore_password"),
        KEYSTORE_PASSWORD_FILE("keystore_password_file"),
        OUTBOUND_KEYSTORE("outbound_keystore"),
        OUTBOUND_KEYSTORE_PASSWORD("outbound_keystore_password"),
        OUTBOUND_KEYSTORE_PASSWORD_FILE("outbound_keystore_password_file"),
        TRUSTSTORE("truststore"),
        TRUSTSTORE_PASSWORD("truststore_password"),
        TRUSTSTORE_PASSWORD_FILE("truststore_password_file"),
        CIPHER_SUITES("cipher_suites"),
        PROTOCOL("protocol"),
        ACCEPTED_PROTOCOLS("accepted_protocols"),
        NAMED_GROUPS("named_groups"),
        JSSE_PROVIDER("jsse_provider"),
        SIGNATURE_SCHEMES("signature_schemes"),
        STORE_PROVIDER("store_provider"),
        ALGORITHM("algorithm"),
        STORE_TYPE("store_type"),
        REQUIRE_CLIENT_AUTH("require_client_auth"),
        REQUIRE_ENDPOINT_VERIFICATION("require_endpoint_verification"),
        ENABLED("enabled"),
        OPTIONAL("optional"),
        MAX_CERTIFICATE_VALIDITY_PERIOD("max_certificate_validity_period"),
        CERTIFICATE_VALIDITY_WARN_THRESHOLD("certificate_validity_warn_threshold");

        final String keyName;

        ConfigKey(String keyName)
        {
            this.keyName = keyName;
        }

        public String toString()
        {
            return keyName;
        }

        static Set<String> asSet()
        {
            Set<String> valueSet = new HashSet<>();
            ConfigKey[] values = values();
            for (ConfigKey key : values)
            {
                valueSet.add(toLowerCaseLocalized(key.toString()));
            }
            return valueSet;
        }
    }

    /*
     * If the ssl_context_factory is configured, most likely it won't use file based keystores and truststores and
     * can choose to completely customize SSL context's creation. Most likely it won't also use keystore_password and
     * truststore_passwords configurations as they are in plaintext format.
     */
    public final ParameterizedClass ssl_context_factory;
    @Redacted
    public final String keystore;
    @Nullable
    @Redacted
    public final String keystore_password;
    @Nullable
    @Redacted
    public final String keystore_password_file;
    @Redacted
    public final String truststore;
    @Nullable
    @Redacted
    public final String truststore_password;
    @Nullable
    @Redacted
    public final String truststore_password_file;
    public final List<String> cipher_suites;
    protected String protocol;
    protected List<String> accepted_protocols;
    // TLS key exchange groups, in preference order, e.g. X25519MLKEM768 for hybrid post-quantum key exchange
    protected List<String> named_groups;
    // Class name of a JSSE provider to use instead of the JDK's or OpenSSL, e.g. BouncyCastle for ML-DSA certificates
    protected String jsse_provider;
    // TLS signature schemes the handshake may use, e.g. mldsa65 for ML-DSA certificates
    protected List<String> signature_schemes;
    // Name of the registered security provider that loads the key and trust stores, e.g. BC
    protected String store_provider;
    public final String algorithm;
    public final String store_type;
    public final String require_client_auth;
    public final boolean require_endpoint_verification;
    // CASSANDRA-18951: optional configuration to restrict the validity period of certificate
    @Nullable
    public final DurationSpec.IntMinutesBound max_certificate_validity_period;
    // When the validity period of the certificate falls under the warn threshold, a log entry will be emmitted
    public final DurationSpec.IntMinutesBound certificate_validity_warn_threshold;

    // ServerEncryptionOptions does not use the enabled flag at all instead using the existing
    // internode_encryption option. So we force this private and expose through isEnabled
    // so users of ServerEncryptionOptions can't accidentally use this when they should use isEnabled
    // Long term we need to refactor ClientEncryptionOptions and ServerEncyrptionOptions to be separate
    // classes so we can choose appropriate configuration for each.
    // See CASSANDRA-15262 and CASSANDRA-15146
    protected Boolean enabled;
    protected Boolean optional;

    // Calculated by calling applyConfig() after populating/parsing
    protected Boolean isEnabled;
    protected Boolean isOptional;

    /*
     * We will wait to initialize this until applyConfig() call to make sure we do it only when the caller is ready
     * to use this option instance.
     */
    public transient ISslContextFactory sslContextFactoryInstance;

    public EncryptionOptions()
    {
        ssl_context_factory = new ParameterizedClass("org.apache.cassandra.security.DefaultSslContextFactory",
                                                     new HashMap<>());
        keystore = "conf/.keystore";
        keystore_password = null;
        keystore_password_file = null;
        truststore = "conf/.truststore";
        truststore_password = null;
        truststore_password_file = null;
        cipher_suites = null;
        protocol = null;
        accepted_protocols = null;
        algorithm = null;
        store_type = "JKS";
        require_client_auth = "false";
        require_endpoint_verification = false;
        enabled = null;
        optional = null;
        max_certificate_validity_period = null;
        certificate_validity_warn_threshold = null;
    }

    public EncryptionOptions(ParameterizedClass ssl_context_factory,
                             String keystore, String keystore_password, String keystore_password_file,
                             String truststore, String truststore_password, String truststore_password_file,
                             List<String> cipher_suites, String protocol, List<String> accepted_protocols,
                             String algorithm, String store_type, String require_client_auth,
                             boolean require_endpoint_verification, Boolean enabled, Boolean optional,
                             DurationSpec.IntMinutesBound max_certificate_validity_period,
                             DurationSpec.IntMinutesBound certificate_validity_warn_threshold)
    {
        this.ssl_context_factory = ssl_context_factory;
        this.keystore = keystore;
        this.keystore_password = keystore_password;
        this.keystore_password_file = keystore_password_file;
        this.truststore = truststore;
        this.truststore_password = truststore_password;
        this.truststore_password_file = truststore_password_file;
        this.cipher_suites = cipher_suites;
        this.protocol = protocol;
        this.accepted_protocols = accepted_protocols;
        this.algorithm = algorithm;
        this.store_type = store_type;
        this.require_client_auth = require_client_auth;
        this.require_endpoint_verification = require_endpoint_verification;
        this.enabled = enabled;
        this.optional = optional;
        this.max_certificate_validity_period = max_certificate_validity_period;
        this.certificate_validity_warn_threshold = certificate_validity_warn_threshold;
    }

    public EncryptionOptions(EncryptionOptions<T> options)
    {
        ssl_context_factory = options.ssl_context_factory;
        keystore = options.keystore;
        keystore_password = options.keystore_password;
        keystore_password_file = options.keystore_password_file;
        truststore = options.truststore;
        truststore_password = options.truststore_password;
        truststore_password_file = options.truststore_password_file;
        cipher_suites = options.cipher_suites;
        protocol = options.protocol;
        accepted_protocols = options.accepted_protocols;
        named_groups = options.named_groups;
        jsse_provider = options.jsse_provider;
        signature_schemes = options.signature_schemes;
        store_provider = options.store_provider;
        algorithm = options.algorithm;
        store_type = options.store_type;
        require_client_auth = options.require_client_auth;
        require_endpoint_verification = options.require_endpoint_verification;
        enabled = options.enabled;
        optional = options.optional;
        max_certificate_validity_period = options.max_certificate_validity_period;
        certificate_validity_warn_threshold = options.certificate_validity_warn_threshold;
    }

    /* Computes enabled and optional before use. Because the configuration can be loaded
     * through pluggable mechanisms this is the only safe way to make sure that
     * enabled and optional are set correctly.
     *
     * It also initializes the ISslContextFactory's instance
     */
    public T applyConfig()
    {
        ensureConfigNotApplied();

        initializeSslContextFactory();

        isEnabled = this.enabled != null && enabled;

        if (optional != null)
        {
            isOptional = optional;
        }
        // If someone is asking for an _insecure_ connection and not explicitly telling us to refuse
        // encrypted connections AND they have a keystore file, we assume they would like to be able
        // to transition to encrypted connections in the future.
        else if (sslContextFactoryInstance.hasKeystore())
        {
            isOptional = !isEnabled;
        }
        else
        {
            // Otherwise if there's no keystore, not possible to establish an optional secure connection
            isOptional = false;
        }
        return (T) this;
    }

    /**
     * Prepares the parameterized keys provided in the configuration for {@link ISslContextFactory} to be passed in
     * as the constructor for its implementation.
     *
     * @throws IllegalArgumentException in case any pre-defined key, as per {@link ConfigKey}, for the encryption
     *                                  options is duplicated in the parameterized keys.
     */
    private void prepareSslContextFactoryParameterizedKeys(Map<String, Object> sslContextFactoryParameters)
    {
        if (ssl_context_factory.parameters != null)
        {
            Set<String> configKeys = ConfigKey.asSet();
            for (Map.Entry<String, String> entry : ssl_context_factory.parameters.entrySet())
            {
                if (configKeys.contains(toLowerCaseLocalized(entry.getKey())))
                {
                    throw new IllegalArgumentException("SslContextFactory " + ssl_context_factory.class_name + " should " +
                                                       "configure '" + entry.getKey() + "' as encryption_options instead of" +
                                                       " parameterized keys");
                }
                sslContextFactoryParameters.put(entry.getKey(), entry.getValue());
            }
        }
    }

    protected void fillSslContextParams(Map<String, Object> sslContextFactoryParameters)
    {
        /*
         * Copy all configs to the Map to pass it on to the ISslContextFactory's implementation
         */
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.KEYSTORE, this.keystore);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.KEYSTORE_PASSWORD, this.keystore_password);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.KEYSTORE_PASSWORD_FILE, this.keystore_password_file);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.TRUSTSTORE, this.truststore);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.TRUSTSTORE_PASSWORD, this.truststore_password);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.TRUSTSTORE_PASSWORD_FILE, this.truststore_password_file);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.CIPHER_SUITES, this.cipher_suites);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.PROTOCOL, this.protocol);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.ACCEPTED_PROTOCOLS, this.accepted_protocols);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.NAMED_GROUPS, this.named_groups);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.JSSE_PROVIDER, this.jsse_provider);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.SIGNATURE_SCHEMES, this.signature_schemes);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.STORE_PROVIDER, this.store_provider);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.ALGORITHM, this.algorithm);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.STORE_TYPE, this.store_type);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.REQUIRE_CLIENT_AUTH, this.require_client_auth);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.REQUIRE_ENDPOINT_VERIFICATION, this.require_endpoint_verification);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.ENABLED, this.enabled);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.OPTIONAL, this.optional);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.MAX_CERTIFICATE_VALIDITY_PERIOD, this.max_certificate_validity_period);
        putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.CERTIFICATE_VALIDITY_WARN_THRESHOLD, this.certificate_validity_warn_threshold);
    }

    private void initializeSslContextFactory()
    {
        Map<String, Object> sslContextFactoryParameters = new HashMap<>();
        prepareSslContextFactoryParameterizedKeys(sslContextFactoryParameters);
        fillSslContextParams(sslContextFactoryParameters);

        if (CassandraRelevantProperties.TEST_JVM_DTEST_DISABLE_SSL.getBoolean())
        {
            sslContextFactoryInstance = new DisableSslContextFactory();
        }
        else
        {
            sslContextFactoryInstance = FBUtilities.newSslContextFactory(ssl_context_factory.class_name,
                                                                         sslContextFactoryParameters);
        }
    }

    protected static void putSslContextFactoryParameter(Map<String, Object> existingParameters, ConfigKey configKey, Object value)
    {
        if (value != null)
        {
            existingParameters.put(configKey.toString(), value);
        }
    }

    private void ensureConfigApplied()
    {
        if (isEnabled == null || isOptional == null)
            throw new IllegalStateException("EncryptionOptions.applyConfig must be called first");
    }

    private void ensureConfigNotApplied()
    {
        if (isEnabled != null || isOptional != null)
            throw new IllegalStateException("EncryptionOptions cannot be changed after configuration applied");
    }

    /**
     * Indicates if the channel should be encrypted. Client and Server uses different logic to determine this
     *
     * @return if the channel should be encrypted
     */
    public Boolean getEnabled()
    {
        ensureConfigApplied();
        return isEnabled;
    }

    /**
     * Sets if encryption should be enabled for this channel. Note that this should only be called by
     * the configuration parser or tests. It is public only for that purpose, mutating enabled state
     * is probably a bad idea.
     *
     * @param enabled value to set
     */
    public void setEnabled(Boolean enabled)
    {
        ensureConfigNotApplied();
        this.enabled = enabled;
    }

    /**
     * Indicates if the channel may be encrypted (but is not required to be).
     * Explicitly providing a value in the configuration take precedent.
     * If no optional value is set and !isEnabled(), then optional connections are allowed
     * if a keystore exists. Without it, it would be impossible to establish the connections.
     * <p>
     * Return type is Boolean even though it can never be null so that snakeyaml can find it
     *
     * @return if the channel may be encrypted
     */
    public Boolean getOptional()
    {
        ensureConfigApplied();
        return isOptional;
    }

    /**
     * Sets if encryption should be optional for this channel. Note that this should only be called by
     * the configuration parser or tests. It is public only for that purpose, mutating enabled state
     * is probably a bad idea.
     *
     * @param optional value to set
     */
    public void setOptional(Boolean optional)
    {
        ensureConfigNotApplied();
        this.optional = optional;
    }

    /**
     * Sets accepted TLS protocol for this channel. Note that this should only be called by
     * the configuration parser or tests. It is public only for that purpose, mutating protocol state
     * is probably a bad idea.
     *
     * @param protocol value to set
     */
    @VisibleForTesting
    public void setProtocol(String protocol)
    {
        this.protocol = protocol;
    }

    public String getProtocol()
    {
        return protocol;
    }

    /**
     * Sets accepted TLS protocols for this channel. Note that this should only be called by
     * the configuration parser or tests. It is public only for that purpose, mutating protocol state
     * is probably a bad idea. The function casing is required for snakeyaml to find this setter for the protected field.
     *
     * @param accepted_protocols value to set
     */
    public void setAcceptedProtocols(List<String> accepted_protocols)
    {
        this.accepted_protocols = accepted_protocols == null ? null : ImmutableList.copyOf(accepted_protocols);
    }

    public List<String> getAcceptedProtocols()
    {
        return sslContextFactoryInstance == null ? null : sslContextFactoryInstance.getAcceptedProtocols();
    }

    /**
     * Sets the TLS key exchange groups for this channel. Note that this should only be called by
     * the configuration parser or tests. The function casing is required for snakeyaml to find this setter
     * for the protected field.
     *
     * @param named_groups value to set
     */
    public void setNamedGroups(List<String> named_groups)
    {
        this.named_groups = named_groups == null ? null : ImmutableList.copyOf(named_groups);
    }

    public List<String> getNamedGroups()
    {
        return sslContextFactoryInstance == null ? null : sslContextFactoryInstance.getNamedGroups();
    }

    /**
     * Sets the JSSE provider class for this channel. Note that this should only be called by the configuration
     * parser or tests. The function casing is required for snakeyaml to find this setter for the protected field.
     *
     * @param jsse_provider value to set
     */
    public void setJsseProvider(String jsse_provider)
    {
        this.jsse_provider = jsse_provider;
    }

    public String getJsseProvider()
    {
        return jsse_provider;
    }

    /**
     * Sets the TLS signature schemes for this channel. Note that this should only be called by the configuration
     * parser or tests. The function casing is required for snakeyaml to find this setter for the protected field.
     *
     * @param signature_schemes value to set
     */
    public void setSignatureSchemes(List<String> signature_schemes)
    {
        this.signature_schemes = signature_schemes == null ? null : ImmutableList.copyOf(signature_schemes);
    }

    public List<String> getSignatureSchemes()
    {
        return sslContextFactoryInstance == null ? null : sslContextFactoryInstance.getSignatureSchemes();
    }

    /**
     * Sets the security provider that loads the key and trust stores. Note that this should only be called by the
     * configuration parser or tests. The function casing is required for snakeyaml to find this setter for the
     * protected field.
     *
     * @param store_provider value to set
     */
    public void setStoreProvider(String store_provider)
    {
        this.store_provider = store_provider;
    }

    public String getStoreProvider()
    {
        return store_provider;
    }

    public ClientEncryptionOptions.ClientAuth getClientAuth()
    {
        return this.require_client_auth == null ? ClientEncryptionOptions.ClientAuth.NOT_REQUIRED : ClientEncryptionOptions.ClientAuth.from(this.require_client_auth);
    }

    public String[] acceptedProtocolsArray()
    {
        List<String> ap = getAcceptedProtocols();
        return ap == null ? null : ap.toArray(new String[0]);
    }

    public List<String> getCipherSuites()
    {
        return sslContextFactoryInstance == null ? null : sslContextFactoryInstance.getCipherSuites();
    }

    public String[] cipherSuitesArray()
    {
        return cipher_suites == null ? null : cipher_suites.toArray(new String[0]);
    }

    public TlsEncryptionPolicy tlsEncryptionPolicy()
    {
        if (getOptional())
        {
            return TlsEncryptionPolicy.OPTIONAL;
        }
        else if (getEnabled())
        {
            return TlsEncryptionPolicy.ENCRYPTED;
        }
        else
        {
            return TlsEncryptionPolicy.UNENCRYPTED;
        }
    }

    /**
     * The method is being mainly used to cache SslContexts therefore, we only consider
     * fields that would make a difference when the TrustStore or KeyStore files are updated
     */
    @Override
    public boolean equals(Object o)
    {
        if (o == this)
            return true;
        if (o == null || getClass() != o.getClass())
            return false;

        EncryptionOptions opt = (EncryptionOptions) o;
        return enabled == opt.enabled &&
               optional == opt.optional &&
               require_client_auth.equals(opt.require_client_auth) &&
               require_endpoint_verification == opt.require_endpoint_verification &&
               Objects.equals(keystore, opt.keystore) &&
               Objects.equals(keystore_password, opt.keystore_password) &&
               Objects.equals(keystore_password_file, opt.keystore_password_file) &&
               Objects.equals(truststore, opt.truststore) &&
               Objects.equals(truststore_password, opt.truststore_password) &&
               Objects.equals(truststore_password_file, opt.truststore_password_file) &&
               Objects.equals(protocol, opt.protocol) &&
               Objects.equals(accepted_protocols, opt.accepted_protocols) &&
               Objects.equals(named_groups, opt.named_groups) &&
               Objects.equals(jsse_provider, opt.jsse_provider) &&
               Objects.equals(signature_schemes, opt.signature_schemes) &&
               Objects.equals(store_provider, opt.store_provider) &&
               Objects.equals(algorithm, opt.algorithm) &&
               Objects.equals(store_type, opt.store_type) &&
               Objects.equals(cipher_suites, opt.cipher_suites) &&
               Objects.equals(ssl_context_factory, opt.ssl_context_factory);
    }

    /**
     * The method is being mainly used to cache SslContexts therefore, we only consider
     * fields that would make a difference when the TrustStore or KeyStore files are updated
     */
    @Override
    public int hashCode()
    {
        int result = 0;
        result += 31 * (keystore == null ? 0 : keystore.hashCode());
        result += 31 * (keystore_password == null ? 0 : keystore_password.hashCode());
        result += 31 * (keystore_password_file == null ? 0 : keystore_password_file.hashCode());
        result += 31 * (truststore == null ? 0 : truststore.hashCode());
        result += 31 * (truststore_password == null ? 0 : truststore_password.hashCode());
        result += 31 * (truststore_password_file == null ? 0 : truststore_password_file.hashCode());
        result += 31 * (protocol == null ? 0 : protocol.hashCode());
        result += 31 * (accepted_protocols == null ? 0 : accepted_protocols.hashCode());
        result += 31 * (named_groups == null ? 0 : named_groups.hashCode());
        result += 31 * (jsse_provider == null ? 0 : jsse_provider.hashCode());
        result += 31 * (signature_schemes == null ? 0 : signature_schemes.hashCode());
        result += 31 * (store_provider == null ? 0 : store_provider.hashCode());
        result += 31 * (algorithm == null ? 0 : algorithm.hashCode());
        result += 31 * (store_type == null ? 0 : store_type.hashCode());
        result += 31 * (enabled == null ? 0 : Boolean.hashCode(enabled));
        result += 31 * (optional == null ? 0 : Boolean.hashCode(optional));
        result += 31 * (cipher_suites == null ? 0 : cipher_suites.hashCode());
        result += 31 * require_client_auth.hashCode();
        result += 31 * Boolean.hashCode(require_endpoint_verification);
        result += 31 * (ssl_context_factory == null ? 0 : ssl_context_factory.hashCode());
        return result;
    }

    public static abstract class Builder<T extends EncryptionOptions<T>>
    {
        ParameterizedClass ssl_context_factory;
        String keystore;
        String keystore_password;
        String keystore_password_file;
        String truststore;
        String truststore_password;
        String truststore_password_file;
        List<String> cipher_suites;
        String protocol;
        List<String> accepted_protocols;
        List<String> named_groups;
        String jsse_provider;
        List<String> signature_schemes;
        String store_provider;
        String algorithm;
        String store_type;
        String require_client_auth;
        boolean require_endpoint_verification;
        DurationSpec.IntMinutesBound max_certificate_validity_period;
        DurationSpec.IntMinutesBound certificate_validity_warn_threshold;
        Boolean enabled;
        Boolean optional;
        Boolean isEnabled;
        Boolean isOptional;

        public Builder(EncryptionOptions<T> options)
        {
            ssl_context_factory = options.ssl_context_factory;
            keystore = options.keystore;
            keystore_password = options.keystore_password;
            keystore_password_file = options.keystore_password_file;
            truststore = options.truststore;
            truststore_password = options.truststore_password;
            truststore_password_file = options.truststore_password_file;
            cipher_suites = options.cipher_suites;
            protocol = options.protocol;
            accepted_protocols = options.accepted_protocols;
            named_groups = options.named_groups;
            jsse_provider = options.jsse_provider;
            signature_schemes = options.signature_schemes;
            store_provider = options.store_provider;
            algorithm = options.algorithm;
            store_type = options.store_type;
            require_client_auth = options.require_client_auth;
            require_endpoint_verification = options.require_endpoint_verification;
            enabled = options.enabled;
            optional = options.optional;
            max_certificate_validity_period = options.max_certificate_validity_period;
            certificate_validity_warn_threshold = options.certificate_validity_warn_threshold;
        }

        public Builder<T> withSslContextFactory(ParameterizedClass sslContextFactoryClass)
        {
            this.ssl_context_factory = sslContextFactoryClass;
            return this;
        }

        public Builder<T> withKeyStore(String keystore)
        {
            this.keystore = keystore;
            return this;
        }

        public Builder<T> withKeyStorePassword(String keystore_password)
        {
            this.keystore_password = keystore_password;
            return this;
        }

        public Builder<T> withKeyStorePasswordFile(String keystore_password_file)
        {
            this.keystore_password_file = keystore_password_file;
            return this;
        }

        public Builder<T> withTrustStore(String truststore)
        {
            this.truststore = truststore;
            return this;
        }

        public Builder<T> withTrustStorePassword(String truststore_password)
        {
            this.truststore_password = truststore_password;
            return this;
        }

        public Builder<T> withTrustStorePasswordFile(String truststore_password_file)
        {
            this.truststore_password_file = truststore_password_file;
            return this;
        }

        public Builder<T> withCipherSuites(List<String> cipher_suites)
        {
            this.cipher_suites = cipher_suites;
            return this;
        }

        public Builder<T> withCipherSuites(String... cipher_suites)
        {
            this.cipher_suites = ImmutableList.copyOf(cipher_suites);
            return this;
        }

        public Builder<T> withProtocol(String protocol)
        {
            this.protocol = protocol;
            return this;
        }

        public Builder<T> withAcceptedProtocols(List<String> accepted_protocols)
        {
            this.accepted_protocols = accepted_protocols == null ? null :
                                      ImmutableList.copyOf(accepted_protocols);
            return this;
        }

        public Builder<T> withNamedGroups(List<String> named_groups)
        {
            this.named_groups = named_groups == null ? null : ImmutableList.copyOf(named_groups);
            return this;
        }

        /**
         * Copies the options that are not part of the constructors and applies the configuration.
         */
        public Builder<T> withJsseProvider(String jsse_provider)
        {
            this.jsse_provider = jsse_provider;
            return this;
        }

        public Builder<T> withSignatureSchemes(List<String> signature_schemes)
        {
            this.signature_schemes = signature_schemes == null ? null : ImmutableList.copyOf(signature_schemes);
            return this;
        }

        public Builder<T> withStoreProvider(String store_provider)
        {
            this.store_provider = store_provider;
            return this;
        }

        protected T finish(T options)
        {
            options.named_groups = named_groups;
            options.jsse_provider = jsse_provider;
            options.signature_schemes = signature_schemes;
            options.store_provider = store_provider;
            return options.applyConfig();
        }

        public Builder<T> withAlgorithm(String algorithm)
        {
            this.algorithm = algorithm;
            return this;
        }

        public Builder<T> withStoreType(String store_type)
        {
            this.store_type = store_type;
            return this;
        }

        public Builder<T> withRequireClientAuth(ClientEncryptionOptions.ClientAuth require_client_auth)
        {
            this.require_client_auth = require_client_auth.value;
            return this;
        }

        public Builder<T> withRequireEndpointVerification(boolean require_endpoint_verification)
        {
            this.require_endpoint_verification = require_endpoint_verification;
            return this;
        }

        public Builder<T> withEnabled(boolean enabled)
        {
            this.enabled = enabled;
            return this;
        }

        public Builder<T> withOptional(Boolean optional)
        {
            this.optional = optional;
            return this;
        }

        public Builder<T> withMaxCertificateValidityPeriod(DurationSpec.IntMinutesBound maxCertificateValidityPeriod)
        {
            this.max_certificate_validity_period = maxCertificateValidityPeriod;
            return this;
        }

        public Builder<T> withCertificateValidityWarnThreshold(DurationSpec.IntMinutesBound certificateValidityWarnThreshold)
        {
            this.certificate_validity_warn_threshold = certificateValidityWarnThreshold;
            return this;
        }

        public abstract T build();
    }

    public static class ClientEncryptionOptions extends EncryptionOptions<ClientEncryptionOptions>
    {
        public ClientEncryptionOptions()
        {
        }

        public ClientEncryptionOptions(ParameterizedClass ssl_context_factory,
                                       String keystore, String keystore_password, String keystore_password_file,
                                       String truststore, String truststore_password, String truststore_password_file,
                                       List<String> cipher_suites, String protocol, List<String> accepted_protocols,
                                       String algorithm, String store_type, String require_client_auth,
                                       boolean require_endpoint_verification, Boolean enabled, Boolean optional,
                                       DurationSpec.IntMinutesBound max_certificate_validity_period,
                                       DurationSpec.IntMinutesBound certificate_validity_warn_threshold)
        {
            super(ssl_context_factory, keystore, keystore_password, keystore_password_file, truststore, truststore_password,
                  truststore_password_file, cipher_suites, protocol, accepted_protocols, algorithm, store_type, require_client_auth,
                  require_endpoint_verification, enabled, optional, max_certificate_validity_period, certificate_validity_warn_threshold);
        }

        public ClientEncryptionOptions(ClientEncryptionOptions options)
        {
            super(options);
        }

        public enum ClientAuth
        {
            REQUIRED("true"),
            NOT_REQUIRED("false"),
            OPTIONAL("optional");
            private final String value;
            private static final Map<String, ClientAuth> VALUES = new HashMap<>();

            static
            {
                for (ClientAuth clientAuth : ClientAuth.values())
                {
                    VALUES.put(clientAuth.value, clientAuth);
                    VALUES.put(toLowerCaseLocalized(clientAuth.name()), clientAuth);
                }
            }

            ClientAuth(String value)
            {
                this.value = value;
            }

            public static ClientAuth from(String value)
            {
                if (VALUES.containsKey(toLowerCaseLocalized(value)))
                {
                    return VALUES.get(toLowerCaseLocalized(value));
                }
                throw new ConfigurationException(value + " is not a valid ClientAuth option");
            }

            public String value()
            {
                return value;
            }
        }

        public static class Builder extends EncryptionOptions.Builder<ClientEncryptionOptions>
        {
            public Builder()
            {
                this(new ClientEncryptionOptions());
            }

            public Builder(ClientEncryptionOptions options)
            {
                super(options);
            }

            @Override
            public ClientEncryptionOptions build()
            {
                return finish(new ClientEncryptionOptions(ssl_context_factory, keystore, keystore_password, keystore_password_file, truststore,
                                                          truststore_password, truststore_password_file, cipher_suites, protocol, accepted_protocols, algorithm,
                                                          store_type, require_client_auth, require_endpoint_verification, enabled,
                                                          optional, max_certificate_validity_period, certificate_validity_warn_threshold));
            }
        }
    }

    public static class ServerEncryptionOptions extends EncryptionOptions<ServerEncryptionOptions>
    {
        private static final Logger logger = LoggerFactory.getLogger(ServerEncryptionOptions.class);

        public enum InternodeEncryption
        {
            all, none, dc, rack
        }

        public final InternodeEncryption internode_encryption;
        @Replaces(oldName = "enable_legacy_ssl_storage_port", deprecated = true)
        public final boolean legacy_ssl_storage_port_enabled;
        public final String outbound_keystore;
        @Nullable
        public final String outbound_keystore_password;
        @Nullable
        public final String outbound_keystore_password_file;

        public ServerEncryptionOptions()
        {
            this.internode_encryption = InternodeEncryption.none;
            this.legacy_ssl_storage_port_enabled = false;
            this.outbound_keystore = null;
            this.outbound_keystore_password = null;
            this.outbound_keystore_password_file = null;
        }

        public ServerEncryptionOptions(ParameterizedClass sslContextFactoryClass, String keystore,
                                       String keystore_password, String keystore_password_file, String outbound_keystore,
                                       String outbound_keystore_password, String outbound_keystore_password_file,
                                       String truststore, String truststore_password, String truststore_password_file,
                                       List<String> cipher_suites, String protocol, List<String> accepted_protocols,
                                       String algorithm, String store_type, String require_client_auth,
                                       boolean require_endpoint_verification, Boolean optional,
                                       InternodeEncryption internode_encryption, boolean legacy_ssl_storage_port_enabled,
                                       DurationSpec.IntMinutesBound maxCertificateAgeMinutes,
                                       DurationSpec.IntMinutesBound certificateValidityWarnThreshold)
        {
            super(sslContextFactoryClass, keystore, keystore_password, keystore_password_file,
                  truststore, truststore_password, truststore_password_file, cipher_suites,
                  protocol, accepted_protocols, algorithm, store_type, require_client_auth, require_endpoint_verification,
                  null, optional, maxCertificateAgeMinutes, certificateValidityWarnThreshold);
            this.internode_encryption = internode_encryption;
            this.legacy_ssl_storage_port_enabled = legacy_ssl_storage_port_enabled;
            this.outbound_keystore = outbound_keystore;
            this.outbound_keystore_password = outbound_keystore_password;
            this.outbound_keystore_password_file = outbound_keystore_password_file;
        }

        public ServerEncryptionOptions(ServerEncryptionOptions options)
        {
            super(options);
            this.internode_encryption = options.internode_encryption;
            this.legacy_ssl_storage_port_enabled = options.legacy_ssl_storage_port_enabled;
            this.outbound_keystore = options.outbound_keystore;
            this.outbound_keystore_password = options.outbound_keystore_password;
            this.outbound_keystore_password_file = options.outbound_keystore_password_file;
        }

        public static class Builder extends EncryptionOptions.Builder<ServerEncryptionOptions>
        {
            private InternodeEncryption internode_encryption;
            private boolean legacy_ssl_storage_port_enabled;
            private String outbound_keystore;
            private String outbound_keystore_password;
            private String outbound_keystore_password_file;

            public Builder()
            {
                this(new ServerEncryptionOptions());
            }

            public Builder(ServerEncryptionOptions options)
            {
                super(options);
                this.internode_encryption = options.internode_encryption;
                this.legacy_ssl_storage_port_enabled = options.legacy_ssl_storage_port_enabled;
                this.outbound_keystore = options.outbound_keystore;
                this.outbound_keystore_password = options.outbound_keystore_password;
                this.outbound_keystore_password_file = options.outbound_keystore_password_file;
            }

            public Builder withInternodeEncryption(InternodeEncryption internode_encryption)
            {
                this.internode_encryption = internode_encryption;
                return this;
            }

            public Builder withLegacySslStoragePort(boolean enable_legacy_ssl_storage_port)
            {
                this.legacy_ssl_storage_port_enabled = enable_legacy_ssl_storage_port;
                return this;
            }

            public Builder withOutboundKeystore(String outboundKeystore)
            {
                this.outbound_keystore = outboundKeystore;
                return this;
            }

            public Builder withOutboundKeystorePassword(String outboundKeystorePassword)
            {
                this.outbound_keystore_password = outboundKeystorePassword;
                return this;
            }

            public Builder withOutboundKeystorePasswordFile(String outboundKeystorePasswordFile)
            {
                this.outbound_keystore_password_file = outboundKeystorePasswordFile;
                return this;
            }

            @Override
            public ServerEncryptionOptions build()
            {
                return finish(new ServerEncryptionOptions(ssl_context_factory, keystore, keystore_password, keystore_password_file,
                                                          outbound_keystore, outbound_keystore_password, outbound_keystore_password_file,
                                                          truststore, truststore_password, truststore_password_file,
                                                          cipher_suites, protocol, accepted_protocols,
                                                          algorithm, store_type, require_client_auth,
                                                          require_endpoint_verification, optional, internode_encryption,
                                                          legacy_ssl_storage_port_enabled, max_certificate_validity_period,
                                                          certificate_validity_warn_threshold));
            }
        }

        @Override
        protected void fillSslContextParams(Map<String, Object> sslContextFactoryParameters)
        {
            super.fillSslContextParams(sslContextFactoryParameters);
            putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.OUTBOUND_KEYSTORE, this.outbound_keystore);
            putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.OUTBOUND_KEYSTORE_PASSWORD, this.outbound_keystore_password);
            putSslContextFactoryParameter(sslContextFactoryParameters, ConfigKey.OUTBOUND_KEYSTORE_PASSWORD_FILE, this.outbound_keystore_password_file);
        }

        @Override
        public ServerEncryptionOptions applyConfig()
        {
            return applyConfigInternal();
        }

        private ServerEncryptionOptions applyConfigInternal()
        {
            super.applyConfig();

            isEnabled = this.internode_encryption != InternodeEncryption.none;

            if (this.enabled != null && this.enabled && !isEnabled)
            {
                logger.warn("Setting server_encryption_options.enabled has no effect, use internode_encryption");
            }

            if (getClientAuth() != ClientEncryptionOptions.ClientAuth.NOT_REQUIRED && (internode_encryption == InternodeEncryption.rack || internode_encryption == InternodeEncryption.dc))
            {
                logger.warn("Setting require_client_auth is incompatible with 'rack' and 'dc' internode_encryption values."
                            + " It is possible for an internode connection to pretend to be in the same rack/dc by spoofing"
                            + " its broadcast address in the handshake and bypass authentication. To ensure that mutual TLS"
                            + " authentication is not bypassed, please set internode_encryption to 'all'. Continuing with"
                            + " insecure configuration.");
            }

            // regardless of the optional flag, if the internode encryption is set to rack or dc
            // it must be optional so that unencrypted connections within the rack or dc can be established.
            isOptional = super.isOptional || internode_encryption == InternodeEncryption.rack || internode_encryption == InternodeEncryption.dc;

            return this;
        }

        public boolean shouldEncrypt(InetAddressAndPort endpoint)
        {
            // When a node is started for the very first time, it has no way to determine whether the seed nodes
            // it makes its initial connections to are in a local or remote datacenter and/or rack. When the node is
            // in this specific state, Locator will return the constant Location.UNKNOWN for any lookup of a peer's
            // location. This is intended to ensure that _all_ peers are treated as remote during this initial phase and
            // that the most strict encryption settings allowable by the internode_encryption settings are applied.
            // Any connections established during this phase, of which there should be few, will be dropped and
            // re-established as soon as the node initialises its local ClusterMetadata and so is able to get accurate
            // topology information for peers.
            Locator locator = DatabaseDescriptor.getLocator();
            switch (internode_encryption)
            {
                case none:
                    return false; // if nothing needs to be encrypted then return immediately.
                case all:
                    break;
                case dc:
                    if (locator.location(endpoint).datacenter.equals(locator.local().datacenter))
                        return false;
                    break;
                case rack:
                    // for rack then check if the DC's are the same.
                    Location remote = locator.location(endpoint);
                    Location local = locator.local();
                    if (remote.rack.equals(local.rack) && remote.datacenter.equals(local.datacenter))
                        return false;
                    break;
            }
            return true;
        }

        /**
         * {@link #isOptional} will be set to {@code true} implicitly for {@code internode_encryption}
         * values of "dc" and "all". This method returns the explicit, raw value of {@link #optional}
         * as set by the user (if set at all).
         */
        public boolean isExplicitlyOptional()
        {
            return optional != null && optional;
        }

        /**
         * The method is being mainly used to cache SslContexts therefore, we only consider
         * fields that would make a difference when the TrustStore or KeyStore files are updated
         */
        @Override
        public boolean equals(Object o)
        {
            if (o == this)
                return true;
            if (o == null || getClass() != o.getClass())
                return false;
            if (!super.equals(o))
                return false;

            ServerEncryptionOptions opt = (ServerEncryptionOptions) o;
            return internode_encryption == opt.internode_encryption &&
                   legacy_ssl_storage_port_enabled == opt.legacy_ssl_storage_port_enabled &&
                   Objects.equals(outbound_keystore, opt.outbound_keystore) &&
                   Objects.equals(outbound_keystore_password, opt.outbound_keystore_password) &&
                   Objects.equals(outbound_keystore_password_file, opt.outbound_keystore_password_file);
        }

        /**
         * The method is being mainly used to cache SslContexts therefore, we only consider
         * fields that would make a difference when the TrustStore or KeyStore files are updated
         */
        @Override
        public int hashCode()
        {
            int result = 0;
            result += 31 * super.hashCode();
            result += 31 * (internode_encryption == null ? 0 : internode_encryption.hashCode());
            result += 31 * Boolean.hashCode(legacy_ssl_storage_port_enabled);
            result += 31 * (outbound_keystore == null ? 0 : outbound_keystore.hashCode());
            result += 31 * (outbound_keystore_password == null ? 0 : outbound_keystore_password.hashCode());
            result += 31 * (outbound_keystore_password_file == null ? 0 : outbound_keystore_password_file.hashCode());
            return result;
        }
    }
}
