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
import java.util.concurrent.atomic.AtomicInteger;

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
import org.apache.cassandra.distributed.shared.WithProperties;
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
import org.apache.cassandra.streaming.messages.IncomingStreamMessage;
import org.apache.cassandra.streaming.messages.StreamMessageHeader;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.config.CassandraRelevantProperties.STREAMING_SESSION_PARALLELTRANSFERS;

/**
 * CASSANDRA-21923: an incoming stream that is still being written when its session is aborted must not leave
 * sstable files behind. Before the fix the receiving node keeps an incomplete generation outside the live set (Data.db
 * without some of its other components), and the next startup can fail with CorruptSSTableException.
 */
public class StreamAbortedWhileWritingTest extends TestBaseImpl
{
    // The first stream on a new inbound channel is rejected before the channel is attached to a session
    @Test
    public void entireSSTable() throws Exception
    {
        abortWhileWriting(true, 1);
    }

    @Test
    public void partialSSTable() throws Exception
    {
        abortWhileWriting(false, 1);
    }

    // A later stream on a channel already attached to the session is rejected by the session, or cut off when the abort
    // closes the channel, depending on how much of it was received
    @Test
    public void entireSSTableOnAttachedChannel() throws Exception
    {
        abortWhileWriting(true, 2);
    }

    @Test
    public void partialSSTableOnAttachedChannel() throws Exception
    {
        abortWhileWriting(false, 2);
    }

    // Two streams still writing to the same receiver when the session aborts: each one's cleanup also deletes the files
    // of the other, which may be created again until that other stream's own cleanup runs
    @Test
    public void entireSSTableConcurrentStreams() throws Exception
    {
        runScenario(true, 2, 2, 0, 2, false);
    }

    @Test
    public void partialSSTableConcurrentStreams() throws Exception
    {
        runScenario(false, 2, 2, 0, 2, false);
    }

    // Receiving a stream fails before it reaches the receiver while the session is still running, as when sending
    // ReceivedMessage fails on a closed channel: the stream must still be aborted, not only its files deleted later
    @Test
    public void entireSSTableReceiveFails() throws Exception
    {
        runScenario(true, 1, 1, 0, 0, true);
    }

    @Test
    public void partialSSTableReceiveFails() throws Exception
    {
        runScenario(false, 1, 1, 0, 0, true);
    }

    /**
     * @param pausedStream which incoming stream on node2 to pause, 1-based; node1 flushes this many sstables and sends
     *                     them one after another over a single channel
     */
    private void abortWhileWriting(boolean entireSSTable, int pausedStream) throws Exception
    {
        runScenario(entireSSTable, pausedStream, 1, pausedStream, 1, false);
    }

    /**
     * @param sstables      how many sstables node1 flushes, and so how many streams node2 receives
     * @param channels      node1's outgoing transfer threads, each with its own file channel
     * @param pausedStream  which incoming stream on node2 to pause, 1-based, or 0 for any
     * @param pauses        how many receives to pause at the same time before node2 aborts its session; 0 for none
     * @param failReceive   whether node2's session fails to receive the first stream it read, without an abort
     */
    private void runScenario(boolean entireSSTable, int sstables, int channels, int pausedStream, int pauses,
                             boolean failReceive) throws Exception
    {
        try (WithProperties properties = new WithProperties().set(STREAMING_SESSION_PARALLELTRANSFERS, channels);
             Cluster cluster = Cluster.build(2)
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
            int rowsPerSSTable = 1000 / sstables;
            for (int i = 0; i < sstables * rowsPerSSTable; i++)
            {
                node1.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, x) VALUES (?, ?)"), i, i);
                if ((i + 1) % rowsPerSSTable == 0)
                    node1.flush(KEYSPACE);
            }
            int endedStreams = failReceive ? 1 : pauses;
            node2.runOnInstance(() -> BBHelper.configure(pausedStream, pauses, failReceive, endedStreams));

            // node2 aborts or fails its own session part way through a receive, so stream errors are expected
            cluster.setUncaughtExceptionsFilter(StreamAbortedWhileWritingTest::isExpectedStreamError);
            node2.nodetoolResult("repair", "-full", KEYSPACE, "tbl"); // fails by design; not asserted
            int paused = node2.callOnInstance(() -> Math.min(BBHelper.paused.get(), BBHelper.pauses));
            Assert.assertEquals("receives paused before the abort; fewer means the race was not exercised",
                                pauses, paused);

            // wait until every late or failed stream has ended, however it ended: each one ends in cleanupAfterAbort
            boolean ended = node2.callOnInstance(() -> BBHelper.streamsEnded.awaitUninterruptibly(1, TimeUnit.MINUTES));
            Assert.assertTrue("a stream that the session did not take was never aborted", ended);

            assertNoLeftoverGenerations(node2);

            // the real-world symptom: with a leftover generation the restart fails
            node2.shutdown().get();
            node2.startup();
        }
    }

    // matched by name: the throwable comes from the instance class loader, so instanceof would not match
    private static boolean isExpectedStreamError(Throwable t)
    {
        for (Throwable cause = t; cause != null; cause = cause.getCause())
        {
            if (String.valueOf(cause.getMessage()).contains(BBHelper.RECEIVE_FAILURE))
                return true;
        }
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
        static final String RECEIVE_FAILURE = "Injected failure to receive a stream (CASSANDRA-21923)";

        static volatile StreamSession firstSession;
        static volatile int pausedStream;
        static volatile int pauses;
        static volatile boolean failReceive;
        static final AtomicInteger streams = new AtomicInteger();
        static final AtomicInteger paused = new AtomicInteger();
        static final AtomicBoolean receiveFailed = new AtomicBoolean();
        static final CountDownLatch receiverAborted = CountDownLatch.newCountDownLatch(1);
        static volatile CountDownLatch streamsEnded;

        public static void configure(int pausedStream, int pauses, boolean failReceive, int endedStreams)
        {
            BBHelper.pausedStream = pausedStream;
            BBHelper.pauses = pauses;
            BBHelper.failReceive = failReceive;
            streamsEnded = CountDownLatch.newCountDownLatch(endedStreams);
        }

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
                           .method(named("cleanupAfterAbort").and(takesArguments(1)))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(StreamSession.class)
                           .method(named("receive").and(takesArguments(1)))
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
            streams.incrementAndGet();
            return zuper.call();
        }

        // CassandraStreamReceiver.abort: signal only after the transaction has been aborted and its files listed
        @SuppressWarnings("unused")
        public static void abort(@SuperCall Callable<Void> zuper) throws Exception
        {
            zuper.call();
            receiverAborted.decrement();
        }

        // CassandraStreamReceiver.cleanupAfterAbort: the last step of a stream the session did not take, whether it was
        // rejected, failed to be received, or its read failed
        @SuppressWarnings("unused")
        public static Throwable cleanupAfterAbort(Throwable accumulate,
                                                  @SuperCall Callable<Throwable> zuper) throws Exception
        {
            Throwable result = zuper.call();
            streamsEnded.decrement();
            return result;
        }

        // StreamSession.receive: fails before the stream reaches the receiver, as a failed ReceivedMessage send would
        @SuppressWarnings("unused")
        public static void receive(IncomingStreamMessage message, @SuperCall Callable<Void> zuper) throws Exception
        {
            if (failReceive && receiveFailed.compareAndSet(false, true))
                throw new RuntimeException(RECEIVE_FAILURE);
            zuper.call();
        }

        // partial path: {Big,Bti}TableWriter.Builder.openDataWriter, after trackNew and before Data.db exists
        @SuppressWarnings("unused")
        @RuntimeType
        public static Object openDataWriter(@SuperCall Callable<Object> zuper) throws Exception
        {
            pauseReceive();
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
                pauseReceive();
            return zuper.call();
        }

        // pauses the writers of the chosen incoming streams until the receiver has been aborted; the last of them to
        // arrive aborts the session, so all of them continue writing after the abort, at the same time
        private static void pauseReceive()
        {
            if ((pausedStream != 0 && streams.get() != pausedStream)
                || !isCaller(CassandraIncomingFile.class.getName(), "read"))
                return;
            int pause = paused.incrementAndGet();
            if (pause > pauses)
                return;
            if (pause == pauses)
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
