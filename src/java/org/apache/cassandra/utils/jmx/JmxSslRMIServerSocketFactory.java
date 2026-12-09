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

import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.List;
import java.util.function.Supplier;

import javax.annotation.Nullable;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLSocket;
import javax.rmi.ssl.SslRMIServerSocketFactory;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth;
import org.apache.cassandra.security.TlsNamedGroups;
import org.apache.cassandra.security.TlsSignatureSchemes;

/**
 * JMX server socket factory that, unlike {@link SslRMIServerSocketFactory}:
 * <ul>
 *   <li>reads the {@link SSLContext} from a supplier on every accepted connection, so the context can be replaced
 *   at runtime;</li>
 *   <li>supports optional client authentication ({@link SSLSocket#setWantClientAuth});</li>
 *   <li>applies the configured TLS key exchange groups and signature schemes;</li>
 *   <li>binds to the given address, e.g. loopback for local-only JMX;</li>
 *   <li>does not reverse-resolve the peer address on accept.</li>
 * </ul>
 * It extends {@link SslRMIServerSocketFactory} for compatibility with code that inspects the factory type.
 */
public class JmxSslRMIServerSocketFactory extends SslRMIServerSocketFactory
{
    @Nullable
    private final InetAddress bindAddress;
    private final Supplier<SSLContext> sslContext;
    @Nullable
    private final String[] enabledCipherSuites;
    @Nullable
    private final String[] enabledProtocols;
    private final ClientAuth clientAuth;
    @Nullable
    private final List<String> namedGroups;
    @Nullable
    private final List<String> signatureSchemes;

    /**
     * @param bindAddress the address to listen on, or null for all interfaces
     * @throws IllegalArgumentException if the cipher suites, protocols or named groups are not supported
     */
    public JmxSslRMIServerSocketFactory(@Nullable InetAddress bindAddress,
                                        Supplier<SSLContext> sslContext,
                                        @Nullable String[] enabledCipherSuites,
                                        @Nullable String[] enabledProtocols,
                                        ClientAuth clientAuth,
                                        @Nullable List<String> namedGroups,
                                        @Nullable List<String> signatureSchemes)
    {
        super(sslContext.get(), enabledCipherSuites, enabledProtocols, clientAuth == ClientAuth.REQUIRED);
        try
        {
            // Fail here rather than on every accept(), which RMI only logs and retries
            TlsNamedGroups.validateForJdk(namedGroups, sslContext.get().getProvider());
            TlsSignatureSchemes.validateForJdk(signatureSchemes);
        }
        catch (SSLException e)
        {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
        this.bindAddress = bindAddress;
        this.sslContext = sslContext;
        this.enabledCipherSuites = enabledCipherSuites == null ? null : enabledCipherSuites.clone();
        this.enabledProtocols = enabledProtocols == null ? null : enabledProtocols.clone();
        this.clientAuth = clientAuth;
        this.namedGroups = namedGroups == null ? null : List.copyOf(namedGroups);
        this.signatureSchemes = signatureSchemes == null ? null : List.copyOf(signatureSchemes);
    }

    @Override
    public ServerSocket createServerSocket(int port) throws IOException
    {
        ServerSocket serverSocket = new ServerSocket()
        {
            @Override
            public Socket accept() throws IOException
            {
                Socket socket = super.accept();
                try
                {
                    return wrap(socket);
                }
                catch (IOException | RuntimeException e)
                {
                    socket.close();
                    throw e;
                }
            }
        };
        try
        {
            serverSocket.setReuseAddress(true);
            serverSocket.bind(new InetSocketAddress(bindAddress, port));
            return serverSocket;
        }
        catch (IOException | RuntimeException e)
        {
            serverSocket.close();
            throw e;
        }
    }

    @VisibleForTesting
    SSLSocket wrap(Socket socket) throws IOException
    {
        SSLSocket sslSocket = (SSLSocket) sslContext.get().getSocketFactory()
                                                    .createSocket(socket, socket.getInetAddress().getHostAddress(), socket.getPort(), true);
        sslSocket.setUseClientMode(false);
        if (enabledCipherSuites != null)
            sslSocket.setEnabledCipherSuites(enabledCipherSuites);
        if (enabledProtocols != null)
            sslSocket.setEnabledProtocols(enabledProtocols);
        switch (clientAuth)
        {
            case REQUIRED:
                sslSocket.setNeedClientAuth(true);
                break;
            case OPTIONAL:
                sslSocket.setWantClientAuth(true);
                break;
            default:
                sslSocket.setNeedClientAuth(false);
        }
        TlsNamedGroups.apply(sslSocket, namedGroups);
        TlsSignatureSchemes.apply(sslSocket, signatureSchemes);
        return sslSocket;
    }

    public ClientAuth getClientAuth()
    {
        return clientAuth;
    }

    @Nullable
    public List<String> getNamedGroups()
    {
        return namedGroups;
    }

    // The context can change at runtime, so value equality is meaningless; RMI shares a port only for the same instance
    @Override
    public boolean equals(Object obj)
    {
        return this == obj;
    }

    @Override
    public int hashCode()
    {
        return System.identityHashCode(this);
    }
}
