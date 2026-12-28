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

import org.apache.cassandra.db.marshal.UTF8Type;

public class Use implements Statement
{
    public final Symbol keyspace;

    public Use(String keyspace)
    {
        this(new Symbol(keyspace, UTF8Type.instance));
    }

    public Use(Symbol keyspace)
    {
        this.keyspace = Objects.requireNonNull(keyspace);
    }

    @Override
    public Kind kind()
    {
        return Kind.USE;
    }

    @Override
    public Statement visit(Visitor v)
    {
        Statement u = v.visit(this);
        if (u != this) return u;

        Symbol visitedKeyspace = keyspace.visit("Use", v);
        return visitedKeyspace == keyspace ? this : new Use(visitedKeyspace);
    }

    @Override
    public void toCQL(StringBuilder sb, CQLFormatter formatter)
    {
        sb.append("USE ");
        keyspace.toCQL(sb, formatter);
    }

    @Override
    public Stream<? extends Element> stream()
    {
        return Stream.of(keyspace);
    }

    @Override
    public String toString()
    {
        return toCQL();
    }
}
