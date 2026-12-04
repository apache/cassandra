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
package org.apache.cassandra.cql3.statements;

import java.util.Set;
import java.util.stream.Collectors;

import org.apache.commons.lang3.builder.ToStringBuilder;
import org.apache.commons.lang3.builder.ToStringStyle;

import org.apache.cassandra.audit.AuditLogContext;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.auth.IAuthorizer;
import org.apache.cassandra.auth.IResource;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.RoleName;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestValidationException;
import org.apache.cassandra.exceptions.UnauthorizedException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.transport.messages.ResultMessage;

public class RevokePermissionsStatement extends PermissionsManagementStatement
{
    public RevokePermissionsStatement(Set<Permission> permissions, IResource resource, RoleName grantee)
    {
        this(permissions, resource, grantee, false);
    }

    public RevokePermissionsStatement(Set<Permission> permissions, IResource resource, RoleName grantee, boolean isAll)
    {
        super(permissions, resource, grantee, isAll);
    }

    @Override
    public void authorize(ClientState state) throws UnauthorizedException
    {
        resource = maybeCorrectResource(resource, state);
        state.ensurePermission(Permission.AUTHORIZE, resource);

        for (Permission p : permissions)
        {
            // On REVOKE ALL, explicit-grant-only permissions (e.g. PROXY) are revoked only if
            // the caller holds them (filtered in execute()), so non-superusers without PROXY
            // can still REVOKE ALL on roles they manage.
            if (!isAll || !Permission.EXPLICIT_GRANT_ONLY.contains(p))
                state.ensurePermission(p, resource);
        }
    }

    public ResultMessage execute(ClientState state) throws RequestValidationException, RequestExecutionException
    {
        Set<Permission> toRevoke = permissions;
        if (isAll)
        {
            toRevoke = permissions.stream()
                                  .filter(p -> !Permission.EXPLICIT_GRANT_ONLY.contains(p) || state.hasPermission(p, resource))
                                  .collect(Collectors.toSet());
        }

        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();
        Set<Permission> revoked = authorizer.revoke(state.getUser(), toRevoke, resource, grantee);

        // We want to warn the client if all the specified permissions have not been revoked and the client did
        // not specify ALL in the query.
        if (!revoked.equals(permissions) && !isAll)
        {
            String permissionsStr = toRevoke.stream()
                                            .filter(permission -> !revoked.contains(permission))
                                            .sorted(Permission::compareTo) // guarantee the order for testing
                                            .map(Permission::name)
                                            .collect(Collectors.joining(", "));

            ClientWarn.instance.warn(String.format("Role '%s' was not granted %s on %s",
                                                   grantee.getRoleName(),
                                                   permissionsStr,
                                                   resource));
        }

        return null;
    }
    
    @Override
    public String toString()
    {
        return ToStringBuilder.reflectionToString(this, ToStringStyle.SHORT_PREFIX_STYLE);
    }

    @Override
    public AuditLogContext getAuditLogContext()
    {
        String keyspace = resource.hasParent() ? resource.getParent().getName() : resource.getName();
        return new AuditLogContext(AuditLogEntryType.REVOKE, keyspace, resource.getName());
    }
}
