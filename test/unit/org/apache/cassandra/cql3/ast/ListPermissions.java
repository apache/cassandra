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

public class ListPermissions implements DCL
{
    public final Optional<Set<Permission>> permissions;
    public final Optional<Resource> resource;
    public final Optional<Symbol> role;
    public final boolean recursive;

    public ListPermissions(Optional<Set<Permission>> permissions,
                           Optional<Resource> resource,
                           Optional<Symbol> role,
                           boolean recursive)
    {
        this.permissions = DCL.copyPermissions(permissions);
        this.resource = Objects.requireNonNull(resource, "resource");
        this.role = Objects.requireNonNull(role, "role");
        this.recursive = recursive;
    }

    public static Builder builder()
    {
        return new Builder();
    }

    public static ListPermissions allOf(String role)
    {
        return builder().of(role).build();
    }

    public static ListPermissions of(Permission permission, String role)
    {
        return builder().permission(permission).of(role).build();
    }

    @Override
    public void toCQL(StringBuilder sb, CQLFormatter formatter)
    {
        sb.append("LIST ");
        DCL.appendPermissions(sb, permissions);
        if (resource.isPresent())
        {
            formatter.section(sb);
            sb.append("ON ");
            resource.get().toCQL(sb, formatter);
        }
        if (role.isPresent())
        {
            formatter.section(sb);
            sb.append("OF ");
            role.get().toCQL(sb, formatter);
        }
        if (!recursive)
        {
            formatter.section(sb);
            sb.append("NORECURSIVE");
        }
    }

    @Override
    public Stream<? extends Element> stream()
    {
        return Stream.concat(resource.stream(), role.stream());
    }

    @Override
    public Statement visit(Visitor v)
    {
        Statement u = v.visit(this);
        if (u != this) return u;

        Optional<Resource> visitedResource = resource.map(r -> r.visit(v));
        Optional<Symbol> visitedRole = role.map(r -> r.visit("ListPermissions", v));
        if (visitedResource.orElse(null) == resource.orElse(null) && visitedRole.orElse(null) == role.orElse(null))
            return this;
        return new ListPermissions(permissions, visitedResource, visitedRole, recursive);
    }

    @Override
    public String toString()
    {
        return toCQL();
    }

    public static class Builder
    {
        private Optional<Set<Permission>> permissions = Optional.empty();
        private Optional<Resource> resource = Optional.empty();
        private Optional<Symbol> role = Optional.empty();
        private boolean recursive = true;

        public Builder permission(Permission permission)
        {
            this.permissions = Optional.of(EnumSet.of(permission));
            return this;
        }

        public Builder on(IResource resource)
        {
            this.resource = Optional.of(Resource.of(resource));
            return this;
        }

        public Builder of(String role)
        {
            this.role = Optional.of(DCL.role(role));
            return this;
        }

        public Builder norecursive()
        {
            this.recursive = false;
            return this;
        }

        public ListPermissions build()
        {
            return new ListPermissions(permissions, resource, role, recursive);
        }
    }
}
