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

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.security.GeneralSecurityException;
import java.security.Provider;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import javax.annotation.Nullable;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.utils.LocalizeString;

import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

/**
 * Applies the configured TLS key exchange groups ({@code named_groups}) to JSSE engines and sockets.
 * <p>
 * {@link SSLParameters#setNamedGroups} only exists since Java 20, so it is looked up reflectively. On older
 * runtimes the groups can only be set JVM-wide through the {@code jdk.tls.namedGroups} system property.
 * <p>
 * JSSE silently drops group names it does not support, so {@link #validateForJdk} rejects them up front, matching
 * the OpenSSL provider which fails to build a context with an unsupported group.
 */
public final class TlsNamedGroups
{
    private static final Logger logger = LoggerFactory.getLogger(TlsNamedGroups.class);

    @Nullable
    private static final MethodHandle SET_NAMED_GROUPS = find("setNamedGroups", void.class, String[].class);
    @Nullable
    private static final MethodHandle GET_NAMED_GROUPS = find("getNamedGroups", String[].class);

    private TlsNamedGroups()
    {
    }

    private static MethodHandle find(String name, Class<?> returnType, Class<?>... parameterTypes)
    {
        try
        {
            return MethodHandles.publicLookup().findVirtual(SSLParameters.class, name,
                                                            MethodType.methodType(returnType, parameterTypes));
        }
        catch (NoSuchMethodException | IllegalAccessException e)
        {
            return null;
        }
    }

    /**
     * @return {@code true} if the running JDK can set named groups per engine or socket
     */
    public static boolean isSupportedByJdk()
    {
        return SET_NAMED_GROUPS != null;
    }

    /**
     * Checks that the running JDK can apply the given groups: it must support setting groups per engine, and
     * each group must be one the default JSSE provider supports.
     *
     * @throws SSLException if groups are configured but the JDK cannot apply them
     */
    public static void validateForJdk(@Nullable List<String> namedGroups) throws SSLException
    {
        validateForJdk(namedGroups, null);
    }

    /**
     * As {@link #validateForJdk(List)}, checking the groups against the given JSSE provider rather than the JDK's.
     */
    public static void validateForJdk(@Nullable List<String> namedGroups, @Nullable Provider provider) throws SSLException
    {
        if (namedGroups == null || namedGroups.isEmpty())
            return;

        if (!isSupportedByJdk())
            throw new SSLException("named_groups requires Java 20 or newer when the JDK TLS provider is used. " +
                                   "Remove named_groups and set the jdk.tls.namedGroups system property instead.");

        try
        {
            SET_NAMED_GROUPS.invoke(new SSLParameters(), (Object) namedGroups.toArray(new String[0]));
        }
        catch (IllegalArgumentException e)
        {
            throw new SSLException("Invalid named_groups " + namedGroups + ": " + e.getMessage(), e);
        }
        catch (Throwable t)
        {
            throw new SSLException("Failed to set named groups " + namedGroups, t);
        }

        if (namedGroups.stream().map(LocalizeString::toLowerCaseLocalized).distinct().count() != namedGroups.size())
            throw new SSLException("Invalid named_groups " + namedGroups + ": duplicate group");

        Set<String> supported = supportedByJdk(provider);
        if (supported == null)
        {
            // e.g. BouncyCastle, which applies the groups but reports none by default
            logger.info("{} does not report its supported named groups, so named_groups {} are not checked",
                        provider == null ? "The JDK TLS provider" : provider.getName(), namedGroups);
            return;
        }
        List<String> unsupported = namedGroups.stream()
                                              .filter(group -> !supported.contains(toLowerCaseLocalized(group)))
                                              .collect(Collectors.toList());
        if (!unsupported.isEmpty())
            throw new SSLException("named_groups " + unsupported + " are not supported by the JDK TLS provider. " +
                                   "Supported groups: " + supported);
    }

    /**
     * @return lower-cased names of the groups the provider enables by default, or null if it does not report them
     */
    @Nullable
    private static Set<String> supportedByJdk(@Nullable Provider provider) throws SSLException
    {
        try
        {
            // A context without key material reports the same groups, without depending on javax.net.ssl.* properties
            SSLContext context = JsseProviders.sslContext(provider);
            context.init(null, null, null);
            SSLParameters defaults = context.createSSLEngine().getSSLParameters();
            String[] groups = (String[]) GET_NAMED_GROUPS.invoke(defaults);
            return groups == null ? null : Arrays.stream(groups).map(LocalizeString::toLowerCaseLocalized).collect(Collectors.toSet());
        }
        catch (GeneralSecurityException e)
        {
            throw new SSLException("Failed to read the JDK's supported named groups", e);
        }
        catch (RuntimeException | Error e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            throw new SSLException("Failed to read the JDK's supported named groups", t);
        }
    }

    public static void apply(SSLEngine engine, @Nullable List<String> namedGroups) throws SSLException
    {
        if (namedGroups == null || namedGroups.isEmpty())
            return;
        SSLParameters parameters = engine.getSSLParameters();
        apply(parameters, namedGroups);
        engine.setSSLParameters(parameters);
    }

    public static void apply(SSLSocket socket, @Nullable List<String> namedGroups) throws SSLException
    {
        if (namedGroups == null || namedGroups.isEmpty())
            return;
        SSLParameters parameters = socket.getSSLParameters();
        apply(parameters, namedGroups);
        socket.setSSLParameters(parameters);
    }

    static void apply(SSLParameters parameters, List<String> namedGroups) throws SSLException
    {
        // Only throws the "requires Java 20" error here; full validation happens when the context is built
        if (!isSupportedByJdk())
            validateForJdk(namedGroups);
        try
        {
            SET_NAMED_GROUPS.invoke(parameters, (Object) namedGroups.toArray(new String[0]));
        }
        catch (RuntimeException | Error e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            throw new SSLException("Failed to set named groups " + namedGroups, t);
        }
    }
}
