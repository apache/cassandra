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

import java.util.Collections;
import java.util.EnumSet;
import java.util.Optional;
import java.util.Set;

import accord.utils.Invariants;

import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.db.marshal.UTF8Type;

public interface DCL extends Statement
{
    @Override
    default Kind kind()
    {
        return Kind.DCL;
    }

    static Symbol role(String name)
    {
        return new Symbol(name, UTF8Type.instance);
    }

    static Optional<Set<Permission>> copyPermissions(Optional<Set<Permission>> permissions)
    {
        return permissions.map(p -> {
            Invariants.requireArgument(!p.isEmpty(), "permissions must not be empty");
            return Collections.unmodifiableSet(EnumSet.copyOf(p));
        });
    }

    static void appendPermissions(StringBuilder sb, Optional<Set<Permission>> permissions)
    {
        if (permissions.isEmpty())
        {
            sb.append("ALL PERMISSIONS");
            return;
        }
        boolean first = true;
        for (Permission p : permissions.get())
        {
            if (!first)
                sb.append(", ");
            sb.append(p.name());
            first = false;
        }
    }
}
