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
package org.apache.cassandra.schema;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UDFunction;
import org.apache.cassandra.cql3.functions.UserFunction;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.tcm.serialization.MetadataSerializer;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * The schema elements that a change created, altered or dropped. Applying it does not depend on the configuration of the
 * node, unlike executing the statement again.
 *
 * It is kept serialized, because reading the elements needs the types and functions of the schema that it applies to.
 */
public final class SchemaDelta
{
    public static final Serializer serializer = new Serializer();

    private final Version version;
    private final ByteBuffer bytes;

    private SchemaDelta(Version version, ByteBuffer bytes)
    {
        this.version = version;
        this.bytes = bytes;
    }

    public static SchemaDelta between(Keyspaces before, Keyspaces after, Version version) throws IOException
    {
        List<String> dropped = new ArrayList<>();
        for (KeyspaceMetadata keyspace : before)
            if (!after.containsKeyspace(keyspace.name))
                dropped.add(keyspace.name);

        List<KeyspaceMetadata> created = new ArrayList<>();
        List<KeyspaceMetadata> altered = new ArrayList<>();
        for (KeyspaceMetadata keyspace : after)
        {
            KeyspaceMetadata previous = before.getNullable(keyspace.name);
            if (previous == null)
                created.add(keyspace);
            else if (previous != keyspace)
                altered.add(keyspace);
        }

        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writeNames(dropped, out);
            out.writeUnsignedVInt32(created.size());
            for (KeyspaceMetadata keyspace : created)
                KeyspaceMetadata.serializer.serialize(keyspace, out, version);
            out.writeUnsignedVInt32(altered.size());
            for (KeyspaceMetadata keyspace : altered)
                writeAltered(before.getNullable(keyspace.name), keyspace, out, version);
            return new SchemaDelta(version, out.asNewBuffer());
        }
    }

    public Keyspaces applyTo(Keyspaces keyspaces) throws IOException
    {
        try (DataInputBuffer in = new DataInputBuffer(bytes, true))
        {
            for (String name : readNames(in))
                keyspaces = keyspaces.without(name);
            int created = in.readUnsignedVInt32();
            for (int i = 0; i < created; i++)
                keyspaces = keyspaces.withAddedOrUpdated(KeyspaceMetadata.serializer.deserialize(in, version));
            int altered = in.readUnsignedVInt32();
            for (int i = 0; i < altered; i++)
                keyspaces = keyspaces.withAddedOrUpdated(readAltered(keyspaces, in, version));
            if (in.available() > 0)
                throw new IOException("Unexpected data after the schema change");
            return keyspaces;
        }
    }

    private static void writeAltered(KeyspaceMetadata before, KeyspaceMetadata after, DataOutputPlus out, Version version) throws IOException
    {
        out.writeUTF(after.name);
        KeyspaceParams.serializer.serialize(after.params, out, version);

        boolean typesAltered = before.types != after.types;
        out.writeBoolean(typesAltered);
        if (typesAltered)
            Types.serializer.serialize(after.types, out, version);

        writeFunctions(before.userFunctions, after.userFunctions, out, version);

        List<String> dropped = new ArrayList<>();
        for (TableMetadata table : before.tables)
            if (after.tables.getNullable(table.name) == null)
                dropped.add(table.name);
        writeNames(dropped, out);
        List<TableMetadata> tables = new ArrayList<>();
        for (TableMetadata table : after.tables)
            if (before.tables.getNullable(table.name) != table)
                tables.add(table);
        out.writeUnsignedVInt32(tables.size());
        for (TableMetadata table : tables)
            TableMetadata.serializer.serialize(table, out, version);

        dropped = new ArrayList<>();
        for (ViewMetadata view : before.views)
            if (after.views.getNullable(view.name()) == null)
                dropped.add(view.name());
        writeNames(dropped, out);
        List<ViewMetadata> views = new ArrayList<>();
        for (ViewMetadata view : after.views)
            if (before.views.getNullable(view.name()) != view)
                views.add(view);
        out.writeUnsignedVInt32(views.size());
        for (ViewMetadata view : views)
            ViewMetadata.serializer.serialize(view, out, version);
    }

    private static KeyspaceMetadata readAltered(Keyspaces keyspaces, DataInputPlus in, Version version) throws IOException
    {
        KeyspaceMetadata keyspace = keyspaces.getNullable(in.readUTF());
        KeyspaceParams params = KeyspaceParams.serializer.deserialize(in, version);
        Types types = in.readBoolean() ? Types.serializer.deserialize(keyspace.name, in, version) : keyspace.types;
        UserFunctions functions = readFunctions(keyspace, types, in, version);

        Tables tables = keyspace.tables;
        for (String name : readNames(in))
            tables = tables.without(name);
        int count = in.readUnsignedVInt32();
        for (int i = 0; i < count; i++)
        {
            TableMetadata table = TableMetadata.serializer.deserialize(in, types, functions, version);
            tables = tables.getNullable(table.name) == null ? tables.with(table) : tables.withSwapped(table);
        }

        Views views = keyspace.views;
        for (String name : readNames(in))
            views = views.without(name);
        count = in.readUnsignedVInt32();
        for (int i = 0; i < count; i++)
        {
            ViewMetadata view = ViewMetadata.serializer.deserialize(in, types, functions, version);
            views = views.getNullable(view.name()) == null ? views.with(view) : views.withSwapped(view);
        }

        return KeyspaceMetadata.create(keyspace.name, params, tables, views, types, functions);
    }

    private static void writeFunctions(UserFunctions before, UserFunctions after, DataOutputPlus out, Version version) throws IOException
    {
        List<UserFunction> dropped = new ArrayList<>();
        for (UserFunction function : before)
            if (!after.find(function.name(), function.argTypes()).isPresent())
                dropped.add(function);
        out.writeUnsignedVInt32(dropped.size());
        for (UserFunction function : dropped)
        {
            out.writeUTF(function.name().name);
            writeNames(function.argumentsList(), out);
        }

        List<UDFunction> functions = new ArrayList<>();
        List<UDAggregate> aggregates = new ArrayList<>();
        for (UserFunction function : after)
        {
            if (before.find(function.name(), function.argTypes()).orElse(null) == function)
                continue;
            if (function instanceof UDFunction)
                functions.add((UDFunction) function);
            else
                aggregates.add((UDAggregate) function);
        }
        out.writeUnsignedVInt32(functions.size());
        for (UDFunction function : functions)
            UDFunction.serializer.serialize(function, out, version);
        out.writeUnsignedVInt32(aggregates.size());
        for (UDAggregate aggregate : aggregates)
            UDAggregate.serializer.serialize(aggregate, out, version);
    }

    private static UserFunctions readFunctions(KeyspaceMetadata keyspace, Types types, DataInputPlus in, Version version) throws IOException
    {
        UserFunctions functions = keyspace.userFunctions;
        int count = in.readUnsignedVInt32();
        for (int i = 0; i < count; i++)
        {
            FunctionName name = new FunctionName(keyspace.name, in.readUTF());
            List<AbstractType<?>> argTypes = new ArrayList<>();
            for (String type : readNames(in))
                argTypes.add(CQLTypeParser.parse(keyspace.name, type, keyspace.types).udfType());
            functions = functions.without(name, argTypes);
        }

        count = in.readUnsignedVInt32();
        for (int i = 0; i < count; i++)
            functions = functions.withAddedOrUpdated(UDFunction.serializer.deserialize(in, types, version));

        count = in.readUnsignedVInt32();
        if (count > 0)
        {
            List<UDFunction> udfs = new ArrayList<>();
            for (UserFunction function : functions)
                if (function instanceof UDFunction)
                    udfs.add((UDFunction) function);
            for (int i = 0; i < count; i++)
                functions = functions.withAddedOrUpdated(UDAggregate.serializer.deserialize(in, types, udfs, version));
        }
        return functions;
    }

    private static void writeNames(List<String> names, DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(names.size());
        for (String name : names)
            out.writeUTF(name);
    }

    private static List<String> readNames(DataInputPlus in) throws IOException
    {
        int count = in.readUnsignedVInt32();
        List<String> names = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            names.add(in.readUTF());
        return names;
    }

    public static class Serializer implements MetadataSerializer<SchemaDelta>
    {
        public void serialize(SchemaDelta t, DataOutputPlus out, Version version) throws IOException
        {
            // the version of the elements, which stays the same when the log entry is serialized again in a later one
            out.writeUnsignedVInt32(t.version.asInt());
            ByteBufferUtil.writeWithVIntLength(t.bytes, out);
        }

        public SchemaDelta deserialize(DataInputPlus in, Version version) throws IOException
        {
            return new SchemaDelta(Version.fromInt(in.readUnsignedVInt32()), ByteBufferUtil.readWithVIntLength(in));
        }

        public long serializedSize(SchemaDelta t, Version version)
        {
            return TypeSizes.sizeofUnsignedVInt(t.version.asInt()) + ByteBufferUtil.serializedSizeWithVIntLength(t.bytes);
        }
    }
}
