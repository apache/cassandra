/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */
package org.apache.cassandra.utils.memory;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import javax.crypto.Cipher;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.experimental.runners.Enclosed;
import org.junit.runner.RunWith;

import org.apache.cassandra.CassandraIsolatedJunit4ClassRunner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.utils.concurrent.Ref;

import static org.apache.cassandra.config.CassandraRelevantProperties.BUFFER_POOL_ATTACHMENT_MODE;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DEBUG_REF_COUNT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertTrue;

/**
 * Runs BufferPoolTest with slab attachments, with and without reference tracing, and checks that the chunk mode
 * attaches chunks, whatever the test JVM's defaults.
 */
@RunWith(Enclosed.class)
public class BufferPoolAttachmentModeTest
{
    @RunWith(CassandraIsolatedJunit4ClassRunner.class)
    public abstract static class Slab extends BufferPoolTest
    {
        private static final WithProperties properties = new WithProperties();

        static void configure(boolean trace)
        {
            properties.set(BUFFER_POOL_ATTACHMENT_MODE, "slab").set(TEST_DEBUG_REF_COUNT, trace);
            assertEquals(trace, Ref.TRACE_ENABLED);
        }

        @AfterClass
        public static void tearDownIsolatedClass() throws InterruptedException, TimeoutException
        {
            properties.close();
            Ref.shutdownReferenceReaper(10, TimeUnit.SECONDS);
        }

        @Test
        public void testAttachmentsAreBuffers()
        {
            for (int size : new int[]{ 512, BufferPool.NORMAL_CHUNK_SIZE })
            {
                ByteBuffer buffer = bufferPool.tryGet(size);
                Object attachment = MemoryUtil.getAttachment(buffer);
                assertNotNull(attachment);
                for (; attachment != null; attachment = MemoryUtil.getAttachment((ByteBuffer) attachment))
                    assertTrue(attachment.getClass().getName(), attachment instanceof ByteBuffer);
                bufferPool.put(buffer);
            }
        }

        @Test
        public void testSunJceGcmWithPooledBuffers() throws Exception
        {
            assertGcmWithPooledBuffers(Cipher.getInstance("AES/GCM/NoPadding", "SunJCE"));
        }
    }

    public static class Untraced extends Slab
    {
        @BeforeClass
        public static void disableTracing()
        {
            configure(false);
        }
    }

    public static class Traced extends Slab
    {
        @BeforeClass
        public static void enableTracing()
        {
            configure(true);
        }
    }

    @RunWith(CassandraIsolatedJunit4ClassRunner.class)
    public static class ForcedChunk
    {
        private static final WithProperties properties = new WithProperties();

        @BeforeClass
        public static void forceChunks()
        {
            properties.set(BUFFER_POOL_ATTACHMENT_MODE, "chunk").set(TEST_DEBUG_REF_COUNT, false);
        }

        @AfterClass
        public static void tearDownIsolatedClass() throws InterruptedException, TimeoutException
        {
            properties.close();
            Ref.shutdownReferenceReaper(10, TimeUnit.SECONDS);
        }

        @Test
        public void testChunkAttachments() throws InterruptedException, TimeoutException
        {
            BufferPool bufferPool = new BufferPool("test_pool", 8 * 1024 * 1024, true);
            try
            {
                ByteBuffer buffer = bufferPool.tryGet(512);
                assertNotNull(buffer);
                BufferPool.Chunk owner = bufferPool.getParentChunk(buffer);
                assertNotNull(owner);
                assertSame(owner, bufferPool.getParentChunk(bufferPool.unwrapBufferPoolManagedBuffer(buffer.duplicate())));
                assertTrue(MemoryUtil.getAttachment(buffer) instanceof BufferPool.Chunk);
                bufferPool.put(buffer);
                assertEquals(0, bufferPool.usedSizeInBytes());
            }
            finally
            {
                bufferPool.shutdownLocalCleaner(10, TimeUnit.SECONDS);
                bufferPool.releaseLocal();
                bufferPool.unsafeReset();
            }
        }
    }
}
