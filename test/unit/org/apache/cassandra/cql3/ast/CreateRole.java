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
import java.util.Optional;
import java.util.stream.Stream;

public class CreateRole implements DCL
{
    public final Symbol role;
    public final boolean ifNotExists;
    public final Optional<Boolean> superuser;
    public final Optional<Boolean> login;
    public final Optional<String> password;

    public CreateRole(Symbol role,
                      boolean ifNotExists,
                      Optional<Boolean> superuser,
                      Optional<Boolean> login,
                      Optional<String> password)
    {
        this.role = Objects.requireNonNull(role, "role");
        this.ifNotExists = ifNotExists;
        this.superuser = Objects.requireNonNull(superuser, "superuser");
        this.login = Objects.requireNonNull(login, "login");
        this.password = Objects.requireNonNull(password, "password");
    }

    public static Builder builder(String role)
    {
        return new Builder(DCL.role(role));
    }

    @Override
    public void toCQL(StringBuilder sb, CQLFormatter formatter)
    {
        sb.append("CREATE ROLE ");
        if (ifNotExists)
            sb.append("IF NOT EXISTS ");
        role.toCQL(sb, formatter);

        if (superuser.isPresent() || login.isPresent() || password.isPresent())
        {
            formatter.section(sb);
            sb.append("WITH ");
            boolean first = true;
            if (superuser.isPresent())
            {
                sb.append("SUPERUSER = ").append(superuser.get());
                first = false;
            }
            if (login.isPresent())
            {
                if (!first)
                    sb.append(" AND ");
                sb.append("LOGIN = ").append(login.get());
                first = false;
            }
            if (password.isPresent())
            {
                if (!first)
                    sb.append(" AND ");
                sb.append("PASSWORD = ");
                Literal.of(password.get()).toCQL(sb, formatter);
            }
        }
    }

    @Override
    public Stream<? extends Element> stream()
    {
        return Stream.of(role);
    }

    @Override
    public Statement visit(Visitor v)
    {
        Statement u = v.visit(this);
        if (u != this) return u;

        Symbol visitedRole = role.visit("CreateRole", v);
        if (visitedRole == role)
            return this;
        return new CreateRole(visitedRole, ifNotExists, superuser, login, password);
    }

    @Override
    public String toString()
    {
        return toCQL();
    }

    public static class Builder
    {
        private final Symbol role;
        private boolean ifNotExists;
        private Optional<Boolean> superuser = Optional.empty();
        private Optional<Boolean> login = Optional.empty();
        private Optional<String> password = Optional.empty();

        public Builder(Symbol role)
        {
            this.role = Objects.requireNonNull(role, "role");
        }

        public Builder ifNotExists()
        {
            this.ifNotExists = true;
            return this;
        }

        public Builder superuser(boolean superuser)
        {
            this.superuser = Optional.of(superuser);
            return this;
        }

        public Builder login(boolean login)
        {
            this.login = Optional.of(login);
            return this;
        }

        public Builder password(String password)
        {
            this.password = Optional.of(password);
            return this;
        }

        public CreateRole build()
        {
            return new CreateRole(role, ifNotExists, superuser, login, password);
        }
    }
}
