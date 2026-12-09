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

import java.net.InetAddress;
import java.util.Arrays;
import java.util.Map;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import javax.management.remote.rmi.RMIConnectorServer;
import javax.net.ssl.SSLContext;
import javax.rmi.ssl.SslRMIClientSocketFactory;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.EncryptionOptions;
import org.apache.cassandra.config.EncryptionOptions.ClientEncryptionOptions.ClientAuth;
import org.apache.cassandra.utils.RMIServerSocketFactoryImpl;

/**
 * Default implementation of the JMX Socket factory.
 */
public final class DefaultJmxSocketFactory extends AbstractJmxSocketFactory
{
    private static final Logger logger = LoggerFactory.getLogger(DefaultJmxSocketFactory.class);

    @Override
    public void configureLocalSocketFactories(Map<String, Object> env, InetAddress serverAddress)
    {
        env.put(RMIConnectorServer.RMI_SERVER_SOCKET_FACTORY_ATTRIBUTE, new RMIServerSocketFactoryImpl(serverAddress));
    }

    @Override
    public void configureSslClientSocketFactory(Map<String, Object> env, InetAddress serverAddress)
    {
        SslRMIClientSocketFactory clientFactory = new SslRMIClientSocketFactory();
        env.put(RMIConnectorServer.RMI_CLIENT_SOCKET_FACTORY_ATTRIBUTE, clientFactory);
        env.put("com.sun.jndi.rmi.factory.socket", clientFactory);
    }

    @Override
    public void configureSslServerSocketFactory(Map<String, Object> env, InetAddress serverAddress, String[] enabledCipherSuites,
                                                String[] enabledProtocols, boolean needClientAuth, SSLContext sslContext)
    {
        configureSslServerSocketFactory(env, new JmxSslRMIServerSocketFactory(serverAddress, () -> sslContext, enabledCipherSuites, enabledProtocols,
                                                                              needClientAuth ? ClientAuth.REQUIRED : ClientAuth.NOT_REQUIRED,
                                                                              null, null));
    }

    @Override
    public void configureSslServerSocketFactory(Map<String, Object> env, InetAddress serverAddress,
                                                EncryptionOptions jmxEncryptionOptions, Supplier<SSLContext> sslContext)
    {
        configureSslServerSocketFactory(env, new JmxSslRMIServerSocketFactory(serverAddress,
                                                                              sslContext,
                                                                              jmxEncryptionOptions.cipherSuitesArray(),
                                                                              jmxEncryptionOptions.acceptedProtocolsArray(),
                                                                              jmxEncryptionOptions.getClientAuth(),
                                                                              jmxEncryptionOptions.getNamedGroups(),
                                                                              jmxEncryptionOptions.getSignatureSchemes()));
    }

    private void configureSslServerSocketFactory(Map<String, Object> env, JmxSslRMIServerSocketFactory serverFactory)
    {
        env.put(RMIConnectorServer.RMI_SERVER_SOCKET_FACTORY_ATTRIBUTE, serverFactory);
        logJmxSslConfig(serverFactory);
    }

    private void logJmxSslConfig(JmxSslRMIServerSocketFactory serverFactory)
    {
        if (logger.isDebugEnabled())
            logger.debug("JMX SSL configuration. { protocols: [{}], cipher_suites: [{}], require_client_auth: {}, named_groups: [{}] }",
                         serverFactory.getEnabledProtocols() == null ? "'JVM defaults'" : Arrays.stream(serverFactory.getEnabledProtocols()).collect(Collectors.joining("','", "'", "'")),
                         serverFactory.getEnabledCipherSuites() == null ? "'JVM defaults'" : Arrays.stream(serverFactory.getEnabledCipherSuites()).collect(Collectors.joining("','", "'", "'")),
                         serverFactory.getClientAuth().value(),
                         serverFactory.getNamedGroups() == null ? "'JVM defaults'" : serverFactory.getNamedGroups().stream().collect(Collectors.joining("','", "'", "'")));
    }
}
