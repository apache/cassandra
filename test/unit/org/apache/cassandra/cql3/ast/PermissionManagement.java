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

package org.apache.cassandra.cql3.ast;

import java.util.EnumSet;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Stream;

import org.apache.cassandra.auth.IResource;
import org.apache.cassandra.auth.Permission;

public class PermissionManagement implements DCL
{
    public final RoleMembership.Action action;
    public final Optional<Set<Permission>> permissions;
    public final Resource resource;
    public final Symbol target;

    public PermissionManagement(RoleMembership.Action action,
                                Optional<Set<Permission>> permissions,
                                Resource resource,
                                Symbol target)
    {
        this.action = Objects.requireNonNull(action, "action");
        this.permissions = DCL.copyPermissions(permissions);
        this.resource = Objects.requireNonNull(resource, "resource");
        this.target = Objects.requireNonNull(target, "target");
    }

    public static PermissionManagement grant(Permission permission, IResource resource, String grantee)
    {
        return grant(EnumSet.of(permission), resource, grantee);
    }

    public static PermissionManagement grant(Set<Permission> permissions, IResource resource, String grantee)
    {
        return new PermissionManagement(RoleMembership.Action.GRANT, Optional.of(permissions), Resource.of(resource), DCL.role(grantee));
    }

    public static PermissionManagement grantAll(IResource resource, String grantee)
    {
        return new PermissionManagement(RoleMembership.Action.GRANT, Optional.empty(), Resource.of(resource), DCL.role(grantee));
    }

    public static PermissionManagement revoke(Permission permission, IResource resource, String revokee)
    {
        return new PermissionManagement(RoleMembership.Action.REVOKE, Optional.of(EnumSet.of(permission)), Resource.of(resource), DCL.role(revokee));
    }

    public static PermissionManagement revokeAll(IResource resource, String revokee)
    {
        return new PermissionManagement(RoleMembership.Action.REVOKE, Optional.empty(), Resource.of(resource), DCL.role(revokee));
    }

    @Override
    public void toCQL(StringBuilder sb, CQLFormatter formatter)
    {
        sb.append(action.verb).append(' ');
        DCL.appendPermissions(sb, permissions);
        formatter.section(sb);
        sb.append("ON ");
        resource.toCQL(sb, formatter);
        formatter.section(sb);
        sb.append(action.preposition).append(' ');
        target.toCQL(sb, formatter);
    }

    @Override
    public Stream<? extends Element> stream()
    {
        return Stream.of(resource, target);
    }

    @Override
    public Statement visit(Visitor v)
    {
        Statement u = v.visit(this);
        if (u != this) return u;

        Resource visitedResource = resource.visit(v);
        Symbol visitedTarget = target.visit("PermissionManagement", v);
        if (visitedResource == resource && visitedTarget == target)
            return this;
        return new PermissionManagement(action, permissions, visitedResource, visitedTarget);
    }

    @Override
    public String toString()
    {
        return toCQL();
    }
}
