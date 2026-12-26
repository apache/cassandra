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

package org.apache.cassandra.auth;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.Map;

import com.google.common.net.InetAddresses;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryHandler;
import org.apache.cassandra.db.guardrails.GuardrailViolatedException;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.utils.ByteBufferUtil;

public final class ProxyExecution
{
    private static final String PAYLOAD_KEY = "ProxyExecute";
    private static final String CLIENT_IP_PAYLOAD_KEY = "ProxyClientIP";
    private static final int MAX_PAYLOAD_LENGTH = 256;

    private ProxyExecution()
    {
    }

    public static QueryState resolve(QueryState state, Map<String, ByteBuffer> customPayload)
    {
        if (customPayload == null || !customPayload.containsKey(PAYLOAD_KEY))
            return state;

        if (!DatabaseDescriptor.getAuthorizer().requireAuthorization())
            throw new ProxyUnauthorizedException(null, null, "Proxy execution requires authorization to be enabled");

        ClientState caller = state.getClientState();
        // Re-validate caller on every proxied request so DC/CIDR revocations apply to open connections
        try
        {
            caller.validateLogin();
        }
        catch (UnauthorizedException e)
        {
            throw new ProxyUnauthorizedException(null, null, e.getMessage());
        }

        String targetName;
        try
        {
            targetName = decode(PAYLOAD_KEY, customPayload.get(PAYLOAD_KEY));
        }
        catch (InvalidRequestException e)
        {
            throw new ProxyInvalidRequestException(null, null, e.getMessage(), e);
        }
        String callerName = caller.getUser().getName();
        if (targetName.equals(callerName))
            return state;

        InetSocketAddress clientAddress;
        try
        {
            clientAddress = decodeClientAddress(customPayload);
        }
        catch (InvalidRequestException e)
        {
            throw new ProxyInvalidRequestException(targetName, null, e.getMessage(), e);
        }
        InetAddress clientIp = clientAddress.getAddress();

        RoleResource target = RoleResource.role(targetName);
        if (!caller.hasPermission(Permission.PROXY, target))
            throw new ProxyUnauthorizedException(targetName, clientIp, String.format("Role '%s' is not authorized to proxy as '%s'", callerName, targetName));

        if (!DatabaseDescriptor.getRoleManager().isExistingRole(target))
            throw new ProxyUnauthorizedException(targetName, clientIp, String.format("Role '%s' does not exist", targetName));

        if (Roles.hasSuperuserStatus(target))
        {
            try
            {
                Guardrails.proxySuperuserEnabled.ensureEnabled(caller);
            }
            catch (GuardrailViolatedException e)
            {
                throw new ProxyInvalidRequestException(targetName, clientIp, e.getMessage(), e);
            }
        }

        if (!Roles.canLogin(target))
            throw new ProxyUnauthorizedException(targetName, clientIp, String.format("Role '%s' is not permitted to log in", targetName));

        AuthenticatedUser targetUser = new AuthenticatedUser(targetName);
        try
        {
            ClientState.validateLogin(targetUser, clientAddress);
        }
        catch (UnauthorizedException e)
        {
            throw new ProxyUnauthorizedException(targetName, clientIp, e.getMessage());
        }

        return new QueryState(caller.withProxiedUser(targetUser, clientAddress),
                              state.generatedTimestamp(),
                              state.generatedNowInSeconds());
    }

    public interface ProxyFailure
    {
        String target();
        InetAddress clientAddress();
    }

    public static final class ProxyUnauthorizedException extends UnauthorizedException implements ProxyFailure
    {
        private final String target;
        private final InetAddress clientAddress;

        public ProxyUnauthorizedException(String target, InetAddress clientAddress, String message)
        {
            super(message);
            this.target = target;
            this.clientAddress = clientAddress;
        }

        @Override
        public String target()
        {
            return target;
        }

        @Override
        public InetAddress clientAddress()
        {
            return clientAddress;
        }
    }

    public static final class ProxyInvalidRequestException extends InvalidRequestException implements ProxyFailure
    {
        private final String target;
        private final InetAddress clientAddress;

        public ProxyInvalidRequestException(String target, InetAddress clientAddress, String message, Throwable cause)
        {
            super(message, cause);
            this.target = target;
            this.clientAddress = clientAddress;
        }

        @Override
        public String target()
        {
            return target;
        }

        @Override
        public InetAddress clientAddress()
        {
            return clientAddress;
        }
    }

    public static void rejectKeyspaceIfProxied(ClientState state, String keyspace)
    {
        if(state.isProxied() && keyspace != null)
            throw new InvalidRequestException("Keyspace option is not supported with proxy execution, use fully qualified names instead");
    }

    public static void rejectUnqualifiedIfProxied(ClientState state, QueryHandler.Prepared prepared)
    {
        if(state.isProxied() && !prepared.fullyQualified && prepared.keyspace != null)
            throw new InvalidRequestException("Unqualified prepared statements are not supported with proxy execution, use fully qualified names instead!");
    }

    private static InetSocketAddress decodeClientAddress(Map<String, ByteBuffer> customPayload)
    {
        if (!customPayload.containsKey(CLIENT_IP_PAYLOAD_KEY))
            throw new InvalidRequestException(CLIENT_IP_PAYLOAD_KEY + " payload is required for proxy execution");

        String ip = decode(CLIENT_IP_PAYLOAD_KEY, customPayload.get(CLIENT_IP_PAYLOAD_KEY));
        try
        {
            return new InetSocketAddress(InetAddresses.forString(ip), 0);
        }
        catch (IllegalArgumentException e)
        {
            throw new InvalidRequestException(CLIENT_IP_PAYLOAD_KEY + " payload value is not a valid IP address", e);
        }
    }

    private static String decode(String key, ByteBuffer value)
    {
        if (value == null || !value.hasRemaining())
            throw new InvalidRequestException(key + " payload value must not be empty");

        if (value.remaining() > MAX_PAYLOAD_LENGTH)
            throw new InvalidRequestException(String.format("%s payload value exceeds maximum length of %d bytes", key, MAX_PAYLOAD_LENGTH));

        String decoded;
        try
        {
            decoded = ByteBufferUtil.string(value);
        }
        catch (CharacterCodingException e)
        {
            throw new InvalidRequestException(key + " payload value is not valid UTF-8", e);
        }

        for (int i = 0; i < decoded.length(); i++)
        {
            if (Character.isISOControl(decoded.charAt(i)))
                throw new InvalidRequestException(key + " payload value must not contain control characters");
        }
        return decoded;
    }
}
