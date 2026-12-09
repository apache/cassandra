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

import java.security.NoSuchAlgorithmException;
import java.security.Provider;
import java.util.concurrent.ConcurrentHashMap;

import javax.annotation.Nullable;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManagerFactory;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Resolves the {@code jsse_provider} encryption option, the class name of a JSSE {@link Provider} used for TLS
 * instead of the JDK's default provider or OpenSSL. For example, BouncyCastle's
 * {@code org.bouncycastle.jsse.provider.BouncyCastleJsseProvider} supports ML-DSA certificates.
 * <p>
 * The provider is not registered with {@link java.security.Security}; it is only used for the TLS objects
 * created from the options naming it. One instance is shared per class name.
 */
public final class JsseProviders
{
    private static final ConcurrentHashMap<String, Provider> providers = new ConcurrentHashMap<>();

    private JsseProviders()
    {
    }

    /**
     * @return the provider for the class name, or null if none is configured
     * @throws SSLException if the class cannot be loaded or instantiated
     */
    @Nullable
    public static Provider get(@Nullable String className) throws SSLException
    {
        if (className == null || className.isEmpty())
            return null;
        try
        {
            return providers.computeIfAbsent(className, name -> FBUtilities.construct(name, "JSSE provider", Provider.class));
        }
        catch (ConfigurationException e)
        {
            throw new SSLException("Cannot load jsse_provider " + className + ": " + e.getMessage(), e);
        }
    }

    public static SSLContext sslContext(@Nullable Provider provider) throws NoSuchAlgorithmException
    {
        return provider == null ? SSLContext.getInstance("TLS") : SSLContext.getInstance("TLS", provider);
    }

    /**
     * @param algorithm the configured algorithm, or null for the provider's (or JDK's) default
     */
    public static KeyManagerFactory keyManagerFactory(@Nullable Provider provider, @Nullable String algorithm) throws NoSuchAlgorithmException
    {
        if (provider == null)
            return KeyManagerFactory.getInstance(algorithm == null ? KeyManagerFactory.getDefaultAlgorithm() : algorithm);
        return KeyManagerFactory.getInstance(algorithm == null ? defaultAlgorithm(provider, "KeyManagerFactory") : algorithm, provider);
    }

    /**
     * @param algorithm the configured algorithm, or null for the provider's (or JDK's) default
     */
    public static TrustManagerFactory trustManagerFactory(@Nullable Provider provider, @Nullable String algorithm) throws NoSuchAlgorithmException
    {
        if (provider == null)
            return TrustManagerFactory.getInstance(algorithm == null ? TrustManagerFactory.getDefaultAlgorithm() : algorithm);
        return TrustManagerFactory.getInstance(algorithm == null ? defaultAlgorithm(provider, "TrustManagerFactory") : algorithm, provider);
    }

    /**
     * Prefers PKIX, the JDK's default trust algorithm and the one key managers need for certificate selection
     * by signature scheme, then whatever the provider offers.
     */
    private static String defaultAlgorithm(Provider provider, String type) throws NoSuchAlgorithmException
    {
        if (provider.getService(type, "PKIX") != null)
            return "PKIX";
        return provider.getServices().stream()
                       .filter(service -> service.getType().equals(type))
                       .map(Provider.Service::getAlgorithm)
                       .findFirst()
                       .orElseThrow(() -> new NoSuchAlgorithmException(provider.getName() + " provides no " + type));
    }
}
