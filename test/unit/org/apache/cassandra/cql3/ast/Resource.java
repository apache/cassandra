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

import java.util.Objects;

import org.apache.cassandra.auth.DataResource;
import org.apache.cassandra.auth.IResource;
import org.apache.cassandra.auth.RoleResource;

public class Resource implements Element
{
    public final IResource resource;

    public Resource(IResource resource)
    {
        this.resource = Objects.requireNonNull(resource, "resource");
    }

    public static Resource of(IResource resource)
    {
        return new Resource(resource);
    }

    public Resource visit(Visitor v)
    {
        if (resource instanceof RoleResource && resource.hasParent())
        {
            Symbol current = DCL.role(((RoleResource) resource).getRoleName());
            Symbol visited = current.visit("Resource", v);
            if (visited != current)
                return Resource.of(RoleResource.role(visited.symbol));
        }
        return this;
    }

    @Override
    public void toCQL(StringBuilder sb, CQLFormatter formatter)
    {
        if (resource instanceof DataResource)
        {
            DataResource d = (DataResource) resource;
            if (d.isRootLevel())
            {
                sb.append("ALL KEYSPACES");
            }
            else if (d.isKeyspaceLevel())
            {
                sb.append("KEYSPACE ");
                Symbol.maybeQuote(sb, d.getKeyspace());
            }
            else if (d.isAllTablesLevel())
            {
                sb.append("ALL TABLES IN KEYSPACE ");
                Symbol.maybeQuote(sb, d.getKeyspace());
            }
            else
            {
                sb.append("TABLE ");
                Symbol.maybeQuote(sb, d.getKeyspace());
                sb.append('.');
                Symbol.maybeQuote(sb, d.getTable());
            }
        }
        else if (resource instanceof RoleResource)
        {
            RoleResource r = (RoleResource) resource;
            if (!r.hasParent())
            {
                sb.append("ALL ROLES");
            }
            else
            {
                sb.append("ROLE ");
                Symbol.maybeQuote(sb, r.getRoleName());
            }
        }
        else
        {
            throw new IllegalArgumentException("Unknown resource: " + resource);
        }
    }

    @Override
    public String toString()
    {
        return toCQL();
    }
}
