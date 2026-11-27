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

package org.apache.cassandra.test.microbench;

import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;

import org.jctools.queues.SpscArrayQueue;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Group;
import org.openjdk.jmh.annotations.GroupThreads;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Control;

import org.apache.cassandra.utils.memory.BufferPool;

import static org.apache.cassandra.config.CassandraRelevantProperties.BUFFER_POOL_ATTACHMENT_MODE;

/**
 * Getting and returning pooled buffers with each attachment layout, on the owning thread and from another thread.
 */
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.NANOSECONDS)
@Warmup(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 1, timeUnit = TimeUnit.SECONDS)
@Fork(value = 3, jvmArgsAppend = "-Xmx512M")
@State(Scope.Benchmark)
public class BufferPoolBench
{
    // The layout is chosen when the first pool is created, so each fork sets it before creating its pool
    @Param({ "chunk", "slab" })
    private String attachments;

    @Param({ "512", "16384" })
    private int size;

    private BufferPool pool;

    @Setup(Level.Trial)
    public void setup()
    {
        BUFFER_POOL_ATTACHMENT_MODE.setString(attachments);
        pool = new BufferPool("bench", 64 << 20, false);
    }

    @State(Scope.Thread)
    public static class ThreadState
    {
        // false keeps emptied chunks in the owning thread's pool, as the networking pool does
        @Param({ "false", "true" })
        private boolean recycle;

        @Setup(Level.Trial)
        public void setup(BufferPoolBench bench)
        {
            bench.pool.setRecycleWhenFreeForCurrentThread(recycle);
        }
    }

    @State(Scope.Group)
    public static class Handoff
    {
        private final SpscArrayQueue<ByteBuffer> queue = new SpscArrayQueue<>(32);
        private BufferPool pool;

        @Setup(Level.Trial)
        public void setup(BufferPoolBench bench)
        {
            pool = bench.pool;
        }

        @TearDown(Level.Iteration)
        public void drain()
        {
            for (ByteBuffer buffer; (buffer = queue.poll()) != null; )
                pool.put(buffer);
        }
    }

    @Benchmark
    public ByteBuffer getPut(ThreadState state)
    {
        ByteBuffer buffer = pool.tryGet(size);
        pool.put(buffer);
        return buffer;
    }

    @Benchmark
    @Group("handoff")
    @GroupThreads(1)
    public void handoffGet(Handoff handoff, Control control)
    {
        ByteBuffer buffer = pool.tryGet(size);
        while (!handoff.queue.offer(buffer))
        {
            if (control.stopMeasurement)
            {
                pool.put(buffer);
                return;
            }
            Thread.onSpinWait();
        }
    }

    @Benchmark
    @Group("handoff")
    @GroupThreads(1)
    public void handoffPut(Handoff handoff, Control control)
    {
        ByteBuffer buffer;
        while ((buffer = handoff.queue.poll()) == null)
        {
            if (control.stopMeasurement)
                return;
            Thread.onSpinWait();
        }
        pool.put(buffer);
    }
}
