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

package org.apache.cassandra.db.tries;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.compress.BufferType;

import static org.apache.cassandra.config.CassandraRelevantProperties.MEMTABLE_OVERHEAD_SIZE;
import static org.apache.cassandra.config.CassandraRelevantProperties.MEMTABLE_TRIE_SIZE_LIMIT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class InMemoryTrieSizeLimitTest
{
    private static final int CONFIGURED_LIMIT_MB = 2;
    private static final int CONFIGURED_THRESHOLD = CONFIGURED_LIMIT_MB * 1024 * 1024;
    private static int initializedThreshold;

    @BeforeClass
    public static void setUpClass()
    {
        try (WithProperties ignored = new WithProperties()
                                      .set(MEMTABLE_TRIE_SIZE_LIMIT, CONFIGURED_LIMIT_MB)
                                      .set(MEMTABLE_OVERHEAD_SIZE, 100))
        {
            initializedThreshold = InMemoryTrie.ALLOCATED_SIZE_THRESHOLD;
        }
    }

    @Test
    public void testStaticThresholdUsesTrieSizeLimitProperty() throws InMemoryTrie.SpaceExhaustedException
    {
        assertEquals(CONFIGURED_THRESHOLD, initializedThreshold);
        assertEquals(CONFIGURED_THRESHOLD, InMemoryTrie.ALLOCATED_SIZE_THRESHOLD);

        InMemoryTrie<String> trie = new InMemoryTrie<>(BufferType.ON_HEAP);
        try
        {
            assertFalse(trie.reachedAllocatedSizeThreshold());
            trie.advanceAllocatedPos(CONFIGURED_THRESHOLD - InMemoryTrie.BLOCK_SIZE);
            assertFalse(trie.reachedAllocatedSizeThreshold());
            trie.advanceAllocatedPos(CONFIGURED_THRESHOLD);
            assertTrue(trie.reachedAllocatedSizeThreshold());
        }
        finally
        {
            trie.discardBuffers();
        }
    }
}
