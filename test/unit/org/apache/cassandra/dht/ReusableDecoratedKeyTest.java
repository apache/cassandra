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

package org.apache.cassandra.dht;

import java.nio.ByteBuffer;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * {@code retainable()} returns a key that survives the next {@code copyKey}, and {@code copyKey(source)}
 * gives the same key that {@code decorateKey} gives.
 */
public class ReusableDecoratedKeyTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void retainableSurvivesTheNextKeyOnMurmur3()
    {
        assertRetainableSurvivesTheNextKey(Murmur3Partitioner.instance, ByteBufferUtil.bytes(1).array());
    }

    @Test
    public void retainableSurvivesTheNextKeyOnMurmur3ForEmptyKey()
    {
        assertRetainableSurvivesTheNextKey(Murmur3Partitioner.instance, new byte[0]);
    }

    @Test
    public void retainableSurvivesTheNextKeyOnLocalPartitioner()
    {
        assertRetainableSurvivesTheNextKey(new LocalPartitioner(Int32Type.instance), ByteBufferUtil.bytes(1).array());
    }

    @Test
    public void retainableSurvivesTheNextKeyOnLocalPartitionerForEmptyKey()
    {
        assertRetainableSurvivesTheNextKey(new LocalPartitioner(Int32Type.instance), new byte[0]);
    }

    @Test
    public void copyFromReusableKeyMatchesDecorateKeyOnMurmur3()
    {
        assertCopyFromReusableKeyMatchesDecorateKey(Murmur3Partitioner.instance, ByteBufferUtil.bytes(1).array());
        assertCopyFromReusableKeyMatchesDecorateKey(Murmur3Partitioner.instance, new byte[0]);
    }

    @Test
    public void copyFromReusableKeyMatchesDecorateKeyOnLocalPartitioner()
    {
        assertCopyFromReusableKeyMatchesDecorateKey(new LocalPartitioner(Int32Type.instance), ByteBufferUtil.bytes(1).array());
    }

    @Test
    public void copyKeyReusesABufferThatFitsExactlyOnMurmur3()
    {
        assertCopyKeyReusesABufferThatFitsExactly(Murmur3Partitioner.instance);
    }

    @Test
    public void copyKeyReusesABufferThatFitsExactlyOnLocalPartitioner()
    {
        assertCopyKeyReusesABufferThatFitsExactly(new LocalPartitioner(Int32Type.instance));
    }

    /** A key that fits the buffer exactly keeps the buffer; a longer key gets a larger one. Both match decorateKey. */
    private static void assertCopyKeyReusesABufferThatFitsExactly(IPartitioner partitioner)
    {
        byte[] fourBytes = ByteBufferUtil.bytes(1).array();
        byte[] eightBytes = ByteBufferUtil.bytes(2L).array();

        ReusableDecoratedKey key = partitioner.createReusableKey(fourBytes.length);
        byte[] buffer = key.keyBytes();
        key.copyKey(ByteBuffer.wrap(fourBytes));
        assertSame(buffer, key.keyBytes());
        assertMatchesDecorateKey(partitioner, fourBytes, key);

        ReusableDecoratedKey source = partitioner.createReusableKey(0);
        source.copyKey(ByteBuffer.wrap(fourBytes));
        ReusableDecoratedKey copy = partitioner.createReusableKey(fourBytes.length);
        buffer = copy.keyBytes();
        copy.copyKey(source);
        assertSame(buffer, copy.keyBytes());
        assertMatchesDecorateKey(partitioner, fourBytes, copy);

        key.copyKey(ByteBuffer.wrap(eightBytes));
        assertNotSame(buffer, key.keyBytes());
        assertTrue(key.keyBytes().length >= eightBytes.length);
        assertMatchesDecorateKey(partitioner, eightBytes, key);
    }

    private static void assertMatchesDecorateKey(IPartitioner partitioner, byte[] bytes, ReusableDecoratedKey actual)
    {
        DecoratedKey expected = partitioner.decorateKey(ByteBuffer.wrap(bytes));
        assertEquals(expected, actual);
        // Compare by order: the reusable key's token subclass is not equals-comparable.
        assertEquals(0, expected.getToken().compareTo(actual.getToken()));
        assertEquals(expected.getKey(), actual.getKey());
    }

    /** copyKey(source) must give the token, bytes and bloom filter hash that decorateKey gives. */
    private static void assertCopyFromReusableKeyMatchesDecorateKey(IPartitioner partitioner, byte[] bytes)
    {
        DecoratedKey expected = partitioner.decorateKey(ByteBuffer.wrap(bytes));
        ReusableDecoratedKey source = partitioner.createReusableKey(0);
        source.copyKey(ByteBuffer.wrap(bytes));
        ReusableDecoratedKey copy = partitioner.createReusableKey(0);
        // Load a different key first, so the assertions fail if copyKey(source) leaves an old token or hash.
        copy.copyKey(ByteBufferUtil.bytes(7));
        copy.copyKey(source);
        source.copyKey(ByteBufferUtil.bytes(9));

        assertEquals(expected, copy);
        assertEquals(0, expected.getToken().compareTo(copy.getToken()));
        assertEquals(expected.getKey(), copy.getKey());
        long[] expectedHash = new long[2];
        long[] copyHash = new long[2];
        expected.filterHash(expectedHash);
        copy.filterHash(copyHash);
        assertArrayEquals(expectedHash, copyHash);
        assertEquals(expected.filterHashLowerBits(), copy.filterHashLowerBits());
    }

    /** retainable() must match decorateKey (class, token, bytes, bloom filter hash) and survive the next key. */
    private static void assertRetainableSurvivesTheNextKey(IPartitioner partitioner, byte[] first)
    {
        byte[] second = ByteBufferUtil.bytes(2).array();
        DecoratedKey expectedFirst = partitioner.decorateKey(ByteBuffer.wrap(first));
        DecoratedKey expectedSecond = partitioner.decorateKey(ByteBuffer.wrap(second));

        ReusableDecoratedKey reusable = partitioner.createReusableKey(0);
        reusable.copyKey(ByteBuffer.wrap(first));
        assertEquals(expectedFirst, reusable);
        // Compare by order: the reusable key's token subclass is not equals-comparable.
        assertEquals(0, expectedFirst.getToken().compareTo(reusable.getToken()));

        DecoratedKey retained = reusable.retainable();
        assertNotSame(reusable, retained);
        reusable.copyKey(ByteBuffer.wrap(second));

        assertEquals(expectedFirst, retained);
        assertEquals(expectedFirst.getClass(), retained.getClass());
        assertEquals(expectedFirst.getToken(), retained.getToken());
        assertEquals(expectedFirst.getKey(), retained.getKey());
        long[] expectedHash = new long[2];
        long[] retainedHash = new long[2];
        expectedFirst.filterHash(expectedHash);
        retained.filterHash(retainedHash);
        assertArrayEquals(expectedHash, retainedHash);
        assertEquals(expectedSecond, reusable);
        // Compare by order: the reusable key's token subclass is not equals-comparable.
        assertEquals(0, expectedSecond.getToken().compareTo(reusable.getToken()));
    }
}
