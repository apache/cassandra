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

package org.apache.cassandra.distributed.test.streaming;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Assert;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.streaming.CassandraIncomingFile;
import org.apache.cassandra.db.streaming.CassandraStreamManager;
import org.apache.cassandra.db.streaming.CassandraStreamReceiver;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableZeroCopyWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.big.BigTableWriter;
import org.apache.cassandra.io.sstable.format.bti.BtiTableWriter;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.streaming.IncomingStream;
import org.apache.cassandra.streaming.StreamSession;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;

/**
 * CASSANDRA-21923: an incoming stream that is still being written when its session is aborted must not leave
 * sstable files behind. Before the fix the receiving node keeps an incomplete generation outside the live set (Data.db
 * without some of its other components), and the next startup can fail with CorruptSSTableException.
 */
public class StreamAbortedWhileWritingTest extends TestBaseImpl
{
    @Test
    public void entireSSTable() throws Exception
    {
        abortWhileWriting(true);
    }

    @Test
    public void partialSSTable() throws Exception
    {
        abortWhileWriting(false);
    }

    private void abortWhileWriting(boolean entireSSTable) throws Exception
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withInstanceInitializer(BBHelper::install)
                                      .withConfig(c -> c.with(Feature.values())
                                                        .set("stream_entire_sstables", entireSSTable)
                                                        .set("autocompaction_on_startup_enabled", false)
                                                        .set("disk_failure_policy", "die"))
                                      .start())
        {
            init(cluster);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, x int)"));
            cluster.forEach(i -> i.nodetoolResult("disableautocompaction").asserts().success());
            IInvokableInstance node1 = cluster.get(1);
            IInvokableInstance node2 = cluster.get(2);
            for (int i = 1; i <= 1000; i++)
                node1.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, x) VALUES (?, ?)"), i, i);
            node1.flush(KEYSPACE);

            // node2 aborts its own session part way through a receive, so stream errors are expected
            cluster.setUncaughtExceptionsFilter(StreamAbortedWhileWritingTest::isExpectedStreamError);
            node2.nodetoolResult("repair", "-full", KEYSPACE, "tbl"); // fails by design; not asserted
            Assert.assertTrue("the receive was never paused, so the race was not exercised",
                              node2.callOnInstance(() -> BBHelper.paused.get()));

            // the late receive is rejected only after it has finished writing
            node2.logs().watchFor("is finished with state ABORTED");

            assertNoLeftoverGenerations(node2);

            // the real-world symptom: with a leftover generation the restart fails
            node2.shutdown().get();
            node2.startup();
        }
    }

    // matched by name: the throwable comes from the instance class loader, so instanceof would not match
    private static boolean isExpectedStreamError(Throwable t)
    {
        return String.valueOf(t.getMessage()).contains("is finished with state")
               || t.getClass().getSimpleName().equals("TransactionAlreadyCompletedException");
    }

    private static void assertNoLeftoverGenerations(IInvokableInstance node)
    {
        node.runOnInstance(() -> {
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
            Set<Descriptor> live = new HashSet<>();
            cfs.getLiveSSTables().forEach(s -> live.add(s.descriptor));
            List<String> leftovers = new ArrayList<>();
            for (File dir : cfs.getDirectories().getCFDirectories())
            {
                for (File data : dir.tryList((d, name) -> name.endsWith("-Data.db")))
                {
                    Descriptor desc = Descriptor.fromFileWithComponent(data, false).left;
                    if (!live.contains(desc))
                        leftovers.add(desc + " " + desc.discoverComponents());
                }
            }
            Assert.assertTrue("generations left on disk outside the live set: " + leftovers, leftovers.isEmpty());
        });
    }

    public static class BBHelper
    {
        static volatile StreamSession firstSession;
        static final AtomicBoolean paused = new AtomicBoolean();
        static final CountDownLatch receiverAborted = CountDownLatch.newCountDownLatch(1);

        public static void install(ClassLoader classLoader, Integer num)
        {
            if (num != 2) // only the receiving node
                return;

            new ByteBuddy().rebase(CassandraStreamManager.class)
                           .method(named("prepareIncomingStream").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(CassandraStreamReceiver.class)
                           .method(named("abort").and(takesArguments(0)))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            // the partial path writes in the configured format: big by default, bti with the "latest" config
            new ByteBuddy().rebase(BigTableWriter.Builder.class)
                           .method(named("openDataWriter").and(takesArguments(0)))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(BtiTableWriter.Builder.class)
                           .method(named("openDataWriter").and(takesArguments(0)))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(SSTableZeroCopyWriter.class)
                           .method(named("makeWriter").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        // CassandraStreamManager.prepareIncomingStream
        @SuppressWarnings("unused")
        public static IncomingStream prepareIncomingStream(StreamSession session,
                                                           StreamMessageHeader header,
                                                           @SuperCall Callable<IncomingStream> zuper) throws Exception
        {
            if (firstSession == null)
                firstSession = session;
            return zuper.call();
        }

        // CassandraStreamReceiver.abort: signal only after the transaction has been aborted and its files listed
        @SuppressWarnings("unused")
        public static void abort(@SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            receiverAborted.decrement();
        }

        // partial path: {Big,Bti}TableWriter.Builder.openDataWriter, after trackNew and before Data.db exists
        @SuppressWarnings("unused")
        @RuntimeType
        public static Object openDataWriter(@SuperCall Callable<Object> zuper) throws Exception
        {
            pauseFirstReceive();
            return zuper.call();
        }

        // entire-sstable path: SSTableZeroCopyWriter.makeWriter, before Data.db is created
        @SuppressWarnings("unused")
        @RuntimeType
        public static Object makeWriter(Descriptor descriptor,
                                        Component component,
                                        @SuperCall Callable<Object> zuper) throws Exception
        {
            if (Components.DATA.equals(component))
                pauseFirstReceive();
            return zuper.call();
        }

        private static void pauseFirstReceive()
        {
            if (!isCaller(CassandraIncomingFile.class.getName(), "read") || !paused.compareAndSet(false, true))
                return;
            firstSession.abort();
            receiverAborted.awaitUninterruptibly(1, TimeUnit.MINUTES);
        }

        private static boolean isCaller(String klass, String method)
        {
            for (StackTraceElement e : Thread.currentThread().getStackTrace())
                if (klass.equals(e.getClassName()) && method.equals(e.getMethodName()))
                    return true;
            return false;
        }
    }
}
