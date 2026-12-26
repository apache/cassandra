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
package org.apache.cassandra.tcm.serialization;

import java.io.IOException;

import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.utils.ByteBufferUtil;

/**
 * Serializes text that can be longer than the 64KiB that {@link java.io.DataOutput#writeUTF} allows. Versions before
 * V11 use that.
 */
public class LongTextSerializer implements MetadataSerializer<String>
{
    public static final LongTextSerializer instance = new LongTextSerializer();

    @Override
    public void serialize(String t, DataOutputPlus out, Version version) throws IOException
    {
        if (version.isAtLeast(Version.V11))
            ByteBufferUtil.writeWithVIntLength(ByteBufferUtil.bytes(t), out);
        else
            out.writeUTF(t);
    }

    @Override
    public String deserialize(DataInputPlus in, Version version) throws IOException
    {
        return version.isAtLeast(Version.V11) ? ByteBufferUtil.string(ByteBufferUtil.readWithVIntLength(in)) : in.readUTF();
    }

    @Override
    public long serializedSize(String t, Version version)
    {
        return version.isAtLeast(Version.V11) ? ByteBufferUtil.serializedSizeWithVIntLength(ByteBufferUtil.bytes(t)) : TypeSizes.sizeof(t);
    }
}
