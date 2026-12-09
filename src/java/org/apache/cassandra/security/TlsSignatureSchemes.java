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
import java.util.List;

import javax.annotation.Nullable;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;

import org.apache.cassandra.utils.LocalizeString;

/**
 * Applies the configured TLS signature schemes ({@code signature_schemes}, e.g. {@code mldsa65}) to JSSE engines
 * and sockets. These are the schemes a peer may use to sign the handshake, so post-quantum certificates such as
 * ML-DSA need their schemes listed when the provider does not enable them by default.
 * <p>
 * {@link SSLParameters#setSignatureSchemes} only exists since Java 19, so it is looked up reflectively. On older
 * runtimes the schemes can only be set JVM-wide through the {@code jdk.tls.server.SignatureSchemes} and
 * {@code jdk.tls.client.SignatureSchemes} system properties. Unknown scheme names are ignored by JSSE; the startup
 * handshake check reports a configuration that leaves no usable scheme.
 */
public final class TlsSignatureSchemes
{
    @Nullable
    private static final MethodHandle SET_SIGNATURE_SCHEMES = find();

    private TlsSignatureSchemes()
    {
    }

    private static MethodHandle find()
    {
        try
        {
            return MethodHandles.publicLookup().findVirtual(SSLParameters.class, "setSignatureSchemes",
                                                            MethodType.methodType(void.class, String[].class));
        }
        catch (NoSuchMethodException | IllegalAccessException e)
        {
            return null;
        }
    }

    /**
     * @return {@code true} if the running JDK can set signature schemes per engine or socket
     */
    public static boolean isSupportedByJdk()
    {
        return SET_SIGNATURE_SCHEMES != null;
    }

    /**
     * Checks that the running JDK can apply the given schemes, and that they have no duplicates or blanks.
     *
     * @throws SSLException if schemes are configured but cannot be applied
     */
    public static void validateForJdk(@Nullable List<String> signatureSchemes) throws SSLException
    {
        if (signatureSchemes == null || signatureSchemes.isEmpty())
            return;

        if (!isSupportedByJdk())
            throw new SSLException("signature_schemes requires Java 19 or newer when a JSSE provider is used. " +
                                   "Remove signature_schemes and set the jdk.tls.server.SignatureSchemes and " +
                                   "jdk.tls.client.SignatureSchemes system properties instead.");

        if (signatureSchemes.stream().map(LocalizeString::toLowerCaseLocalized).distinct().count() != signatureSchemes.size())
            throw new SSLException("Invalid signature_schemes " + signatureSchemes + ": duplicate scheme");

        set(new SSLParameters(), signatureSchemes);
    }

    public static void apply(SSLEngine engine, @Nullable List<String> signatureSchemes) throws SSLException
    {
        if (signatureSchemes == null || signatureSchemes.isEmpty())
            return;
        SSLParameters parameters = engine.getSSLParameters();
        set(parameters, signatureSchemes);
        engine.setSSLParameters(parameters);
    }

    public static void apply(SSLSocket socket, @Nullable List<String> signatureSchemes) throws SSLException
    {
        if (signatureSchemes == null || signatureSchemes.isEmpty())
            return;
        SSLParameters parameters = socket.getSSLParameters();
        set(parameters, signatureSchemes);
        socket.setSSLParameters(parameters);
    }

    private static void set(SSLParameters parameters, List<String> signatureSchemes) throws SSLException
    {
        if (!isSupportedByJdk())
            validateForJdk(signatureSchemes);
        try
        {
            SET_SIGNATURE_SCHEMES.invoke(parameters, (Object) signatureSchemes.toArray(new String[0]));
        }
        catch (IllegalArgumentException e)
        {
            throw new SSLException("Invalid signature_schemes " + signatureSchemes + ": " + e.getMessage(), e);
        }
        catch (RuntimeException | Error e)
        {
            throw e;
        }
        catch (Throwable t)
        {
            throw new SSLException("Failed to set signature schemes " + signatureSchemes, t);
        }
    }
}
