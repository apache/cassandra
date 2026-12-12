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

package org.apache.cassandra.distributed.test;

import java.util.Collections;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.IntStream;

import com.google.common.collect.ImmutableMap;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.FixedValue;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import org.apache.cassandra.db.partitions.AtomicBTreePartition;
import org.apache.cassandra.db.partitions.BTreePartitionData;
import org.apache.cassandra.db.partitions.BTreePartitionUpdater;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.junit.Assert.assertEquals;


public class HotPartitionMemtableWasteTest extends TestBaseImpl
{
    @Test
    public void writersInPessimisticModeTakeTurns() throws Throwable
    {
        try (Cluster cluster = init(builder().withNodes(1)
                                             .withInstanceInitializer((cl, node) -> {
                                                 new ByteBuddy().rebase(AtomicBTreePartition.class)
                                                                .method(named("shouldLock"))
                                                                .intercept(FixedValue.value(true))
                                                                .make()
                                                                .load(cl, ClassLoadingStrategy.Default.INJECTION);
                                                 new ByteBuddy().rebase(BTreePartitionUpdater.class)
                                                                .method(named("makeMergedPartition"))
                                                                .intercept(MethodDelegation.to(CountHotMerges.class))
                                                                .make()
                                                                .load(cl, ClassLoadingStrategy.Default.INJECTION);
                                             })
                                             .withConfig(c -> c.set("memtable", ImmutableMap.of("configurations", ImmutableMap.of(
                                                                   "default", ImmutableMap.of("class_name", "SkipListMemtable"))))
                                                               .set("memtable_heap_space", "4GiB"))
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.hot (pk int, ck int, PRIMARY KEY (pk, ck))"));

            int concurrentClients = 32;
            int batchesPerClient = 100;
            int rowsPerBatch = 50;

            String insert = withKeyspace("INSERT INTO %s.hot (pk, ck) VALUES (0, ?);");
            String batch = "BEGIN UNLOGGED BATCH " + insert.repeat(rowsPerBatch) + " APPLY BATCH";

            AtomicInteger nextRow = new AtomicInteger();
            Callable<Object> client = Executors.callable(() -> {
                for (int b = 0; b < batchesPerClient; b++)
                    cluster.coordinator(1).execute(batch, ConsistencyLevel.ONE,
                                                   IntStream.range(0, rowsPerBatch).mapToObj(r -> nextRow.getAndIncrement()).toArray());
            });
            ExecutorService clients = Executors.newFixedThreadPool(concurrentClients);
            try
            {
                for (Future<Object> f : clients.invokeAll(Collections.nCopies(concurrentClients, client)))
                    f.get();
            }
            finally
            {
                clients.shutdown();
            }

            long writes = concurrentClients * batchesPerClient;
            long merges = cluster.get(1).callOnInstance(() -> CountHotMerges.merges.get());
            assertEquals(writes, merges);
        }
    }

    public static class CountHotMerges
    {
        static final AtomicLong merges = new AtomicLong();

        @SuppressWarnings("unused")
        public static BTreePartitionData makeMergedPartition(BTreePartitionData current, PartitionUpdate update,
                                                             @SuperCall Callable<BTreePartitionData> original) throws Exception
        {
            if (update.metadata().name.equals("hot"))
                merges.incrementAndGet();
            return original.call();
        }
    }
}
