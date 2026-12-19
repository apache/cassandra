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
import java.util.stream.Stream;

public class RoleMembership implements DCL
{
    public enum Action
    {
        GRANT("GRANT", "TO"),
        REVOKE("REVOKE", "FROM");

        final String verb;
        final String preposition;

        Action(String verb, String preposition)
        {
            this.verb = verb;
            this.preposition = preposition;
        }
    }

    public final Action action;
    public final Symbol role;
    public final Symbol target;

    public RoleMembership(Action action, Symbol role, Symbol target)
    {
        this.action = Objects.requireNonNull(action, "action");
        this.role = Objects.requireNonNull(role, "role");
        this.target = Objects.requireNonNull(target, "target");
    }

    public static RoleMembership grant(String role, String grantee)
    {
        return new RoleMembership(Action.GRANT, DCL.role(role), DCL.role(grantee));
    }

    public static RoleMembership revoke(String role, String revokee)
    {
        return new RoleMembership(Action.REVOKE, DCL.role(role), DCL.role(revokee));
    }

    @Override
    public void toCQL(StringBuilder sb, CQLFormatter formatter)
    {
        sb.append(action.verb).append(' ');
        role.toCQL(sb, formatter);
        formatter.section(sb);
        sb.append(action.preposition).append(' ');
        target.toCQL(sb, formatter);
    }

    @Override
    public Stream<? extends Element> stream()
    {
        return Stream.of(role, target);
    }

    @Override
    public Statement visit(Visitor v)
    {
        Statement u = v.visit(this);
        if (u != this) return u;

        Symbol visitedRole = role.visit("RoleMembership", v);
        Symbol visitedTarget = target.visit("RoleMembership", v);
        if (visitedRole == role && visitedTarget == target)
            return this;
        return new RoleMembership(action, visitedRole, visitedTarget);
    }

    @Override
    public String toString()
    {
        return toCQL();
    }
}
