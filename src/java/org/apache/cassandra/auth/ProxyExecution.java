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

import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.util.Map;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Datacenters;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.utils.ByteBufferUtil;

public final class ProxyExecution
{
    private static final String PAYLOAD_KEY = "ProxyExecute";

    private ProxyExecution()
    {
    }

    public static QueryState resolve(QueryState state, Map<String, ByteBuffer> customPayload)
    {
        if (customPayload == null || !customPayload.containsKey(PAYLOAD_KEY))
            return state;

        if (!DatabaseDescriptor.getAuthorizer().requireAuthorization())
            throw new UnauthorizedException("Proxy execution requires authorization to be enabled");

        ClientState caller = state.getClientState();
        caller.validateLogin();

        String targetName = decode(customPayload.get(PAYLOAD_KEY));
        String callerName = caller.getUser().getName();
        if (targetName.equals(callerName))
            return state;

        RoleResource target = RoleResource.role(targetName);
        if (!caller.hasPermission(Permission.PROXY, target))
            throw new ProxyUnauthorizedException(targetName, String.format("Role '%s' is not authorized to proxy as '%s'", callerName, targetName));

        if (!DatabaseDescriptor.getRoleManager().isExistingRole(target))
            throw new ProxyUnauthorizedException(targetName, String.format("Role '%s' does not exist", targetName));

        if (Roles.hasSuperuserStatus(target))
            throw new ProxyUnauthorizedException(targetName, String.format("Proxy execution as superuser '%s' is not allowed", targetName));

        if (!Roles.canLogin(target))
            throw new ProxyUnauthorizedException(targetName, String.format("Role '%s' is not permitted to log in", targetName));

        AuthenticatedUser targetUser = new AuthenticatedUser(targetName);
        if (!targetUser.hasLocalAccess())
            throw new ProxyUnauthorizedException(targetName, String.format("Role '%s' does not have access to this datacenter (%s)", targetName, Datacenters.thisDatacenter()));

        return new QueryState(caller.withProxiedUser(targetUser), state.generatedTimestamp(), state.generatedNowInSeconds());
    }

    public static final class ProxyUnauthorizedException extends UnauthorizedException
    {
        public final String target;

        public ProxyUnauthorizedException(String target, String message)
        {
            super(message);
            this.target = target;
        }
    }

    private static String decode(ByteBuffer value)
    {
        if (value == null || !value.hasRemaining())
            throw new InvalidRequestException(PAYLOAD_KEY + " payload value must not be empty");

        try
        {
            return ByteBufferUtil.string(value);
        }
        catch (CharacterCodingException e)
        {
            throw new InvalidRequestException(PAYLOAD_KEY + " payload value is not valid UTF-8", e);
        }
    }
}
