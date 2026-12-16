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

package org.apache.cassandra.distributed.test.hostreplacement;

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.Lists;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Assert;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.ICoordinator;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.replication.MutationJournal;
import org.apache.cassandra.replication.MutationSummary;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.tcm.ClusterMetadata;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingJoin;
import static org.apache.cassandra.distributed.shared.ClusterUtils.replaceHostAndStart;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.apache.cassandra.distributed.test.tracking.MutationTrackingUtils.assertMatchingSummaryForTable;
import static org.apache.cassandra.distributed.test.tracking.MutationTrackingUtils.summaryForTable;
import static org.assertj.core.api.Assertions.assertThat;

public class TrackedHostReplacementTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(TrackedHostReplacementTest.class);

    private static final String KEYSPACE = "test_ks";
    private static final String TABLE = "test_table";
    private static final String QUALIFIED_TABLE_NAME = KEYSPACE + '.' + TABLE;

    private static void pauseLogBroadcasts(Cluster cluster, boolean pause)
    {
        cluster.stream()
               .filter(node -> !node.isShutdown())
               .forEach(node -> node.runOnInstance(() -> {
                   MutationTrackingService.instance().pauseOffsetBroadcast(pause);
               }));
    }

    private static void awaitFullReconciliation(Cluster cluster, int ids) throws InterruptedException
    {
        for (int i = 0; i < 20; i++)
        {
            int attempt = i + 1;
            boolean fullyReconciled = cluster.stream().filter(node -> !node.isShutdown()).allMatch(node -> {
                MutationSummary summary = summaryForTable(node, KEYSPACE, TABLE);
                if (summary.unreconciledIds() == 0 && summary.reconciledIds() == ids)
                    return true;

                logger.info("Not yet fully reconciled (reconciled: {}, unreconciled:{}, expected:{}) - attempt {} summary: {}",
                            summary.reconciledIds(), summary.unreconciledIds(), ids, attempt, summary);
                return false;
            });

            if (fullyReconciled)
                return;

            Thread.sleep(1000);
        }

        cluster.stream().filter(node -> !node.isShutdown()).forEach(node -> {
            MutationSummary summary = summaryForTable(node, KEYSPACE, TABLE);
            Assert.assertEquals(node + " unreconciledIds", 0, summary.unreconciledIds());
            Assert.assertEquals(node + " reconciledIds", ids, summary.reconciledIds());
        });
    }
    @Test
    public void testBasicTrackedHostReplacement() throws Exception
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        try (Cluster cluster = init(Cluster.build(3)
                                          .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP))
                                          .withTokenSupplier(node -> even.token(node == 4 ? 3 : node))
                                          .start()))
        {
            setupTrackedKeyspace(cluster);

            // write some initial data
            writeDataRange(cluster, 0, 10);
            awaitFullReconciliation(cluster, 10);
            verifyLocalDataContents(cluster, 0, 10);

            IInvokableInstance victimNode = cluster.get(3);
            Set<String> victimTokens = getNodeTokens(victimNode);

            // Stop the victim node
            stopUnchecked(victimNode);

            // Write more data while victim is down
            writeDataRange(cluster, 10, 20);

            // Verify remaining nodes have the new data
            verifyLocalDataContents(Arrays.asList(cluster.get(1), cluster.get(2)), 10, 20);

            pauseLogBroadcasts(cluster, true);
            MutationSummary expectedSummary = summaryForTable(cluster.get(1), KEYSPACE, TABLE);
            Assert.assertEquals(10, expectedSummary.reconciledIds());
            Assert.assertEquals(10, expectedSummary.unreconciledIds());

            // Replace the node
            IInvokableInstance replacementNode = replaceHostAndStart(cluster, victimNode);

            // Wait for replacement to complete
            awaitRingJoin(cluster.get(1), replacementNode);
            awaitRingJoin(cluster.get(2), replacementNode);
            awaitRingJoin(replacementNode, cluster.get(1));
            awaitRingJoin(replacementNode, cluster.get(2));

            // confirm replacement node took over victim's token ranges
            Set<String> replacementTokens = getNodeTokens(replacementNode);
            assertThat(replacementTokens).as("Replacement node should have same tokens as victim")
                                         .isEqualTo(victimTokens);

            assertMatchingSummaryForTable(replacementNode, KEYSPACE, TABLE, expectedSummary);

            List<IInvokableInstance> remainingNodes = List.of(cluster.get(1), cluster.get(2), replacementNode);
            // Verify all nodes have all writes
            verifyLocalDataContents(remainingNodes, 0, 20);


            // unpause id broadcast. all nodes should now reach full reconciliation, even though the replica set has changed
            pauseLogBroadcasts(cluster, false);
            awaitFullReconciliation(cluster, 20);

            // Write new data and verify replacement node handles writes for its ranges
            writeDataRange(cluster, 20, 25);

            awaitFullReconciliation(cluster, 25);
            verifyLocalDataContents(remainingNodes, 20, 25);
        }
    }

    /**
     * Test host replacement with writes to the cluster during replacement bootstrap.
     */
    @Test
    public void testTrackedHostReplacementWithOngoingWrites() throws Exception
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        try (Cluster cluster = init(Cluster.build(3)
                                          .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP))
                                          .withTokenSupplier(node -> even.token(node == 4 ? 3 : node))
                                          .start()))
        {
            final int numInitialWrites = 10;
            setupTrackedKeyspace(cluster);

            // Phase 1: Establish baseline mutation tracking state
            writeDataRange(cluster, 0, numInitialWrites);
            awaitFullReconciliation(cluster, numInitialWrites);
            verifyLocalDataContents(cluster, 0, numInitialWrites);

            // Capture victim's exact mutation tracking state for streaming validation
            IInvokableInstance victim = cluster.get(3);
            Set<String> victimTokens = getNodeTokens(victim);

            // Phase 2: Stop victim and start replacement bootstrap
            AtomicBoolean replacementCompleted = new AtomicBoolean(false);
            AtomicInteger totalWrites = new AtomicInteger(numInitialWrites);


            Thread thread = new Thread(() -> {
                while (!replacementCompleted.get())
                {
                    int key = totalWrites.getAndIncrement();
                    writeDataToCluster(cluster.coordinator((key % 2) + 1), key, key * 10);
                }
            });
            thread.start();

            stopUnchecked(victim);
            IInvokableInstance replacementNode = replaceHostAndStart(cluster, victim);

            // Wait for replacement to complete
            awaitRingJoin(cluster.get(1), replacementNode);
            awaitRingJoin(cluster.get(2), replacementNode);
            awaitRingJoin(replacementNode, cluster.get(1));
            awaitRingJoin(replacementNode, cluster.get(2));

            // confirm replacement node took over victim's token ranges
            Set<String> replacementTokens = getNodeTokens(replacementNode);
            assertThat(replacementTokens).as("Replacement node should have same tokens as victim")
                                         .isEqualTo(victimTokens);

            // stop concurrent writes
            replacementCompleted.set(true);
            thread.join();

            if (totalWrites.get() == numInitialWrites)
                throw new AssertionError("No concurrent writes were performed during replacement");

            logger.info("Total writes performed: {} ", totalWrites.get());

            List<IInvokableInstance> remainingNodes = List.of(cluster.get(1), cluster.get(2), replacementNode);

            // wait for all nodes to reach full reconciliation and verify data
            awaitFullReconciliation(cluster, totalWrites.get());
            verifyLocalDataContents(remainingNodes, 0, totalWrites.get());
        }
    }

    @Test
    public void testTrackedHostReplacementWithLargeDataSet() throws Exception
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP))
                                            .withTokenSupplier(node -> even.token(node == 4 ? 3 : node))
                                           .start()))
        {
            setupTrackedKeyspace(cluster);

            // Phase 1: Create initial SSTable generation (Generation 1)
            writeDataRange(cluster, 0, 30);
            flushAllNodes(cluster); // Creates first SSTable generation
            advanceMutationLogSegment(cluster);

            // Phase 2: Add data and create overlapping SSTable generation (Generation 2)
            writeDataRange(cluster, 30, 60);
            flushAllNodes(cluster); // Creates second SSTable generation with overlapping keys
            advanceMutationLogSegment(cluster);

            // Phase 3: Create final SSTable generation with different key distribution (Generation 3)
            writeDataRange(cluster, 60, 90);
            flushAllNodes(cluster); // Creates third SSTable generation
            advanceMutationLogSegment(cluster);

            // Capture victim mutation tracking baseline before replacement
            IInvokableInstance nodeToReplace = cluster.get(3);
            Set<String> victimTokens = getNodeTokens(nodeToReplace);

            // Stop victim node and write additional data to create streaming complexity
            nodeToReplace.shutdown().get();

            // Write additional data while victim is down
            writeDataRange(cluster, 90, 120);
            // don't flush


            // Replace the node
            IInvokableInstance replacementNode = replaceHostAndStart(cluster, nodeToReplace);

            // Wait for replacement to complete
            awaitRingJoin(cluster.get(1), replacementNode);
            awaitRingJoin(cluster.get(2), replacementNode);
            awaitRingJoin(replacementNode, cluster.get(1));
            awaitRingJoin(replacementNode, cluster.get(2));

            // confirm replacement node took over victim's token ranges
            Set<String> replacementTokens = getNodeTokens(replacementNode);
            assertThat(replacementTokens).as("Replacement node should have same tokens as victim")
                                         .isEqualTo(victimTokens);

            List<IInvokableInstance> remainingNodes = List.of(cluster.get(1), cluster.get(2), replacementNode);

            // wait for all nodes to reach full reconciliation and verify data
            awaitFullReconciliation(cluster, 120);
            verifyLocalDataContents(remainingNodes, 0, 120);
        }
    }

    @Test
    public void testTrackedHostReplacementWithNoFilesToStream() throws Exception
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3, 1);
        ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "replace-node");
            t.setDaemon(true);
            return t;
        });
        Cluster cluster = init(Cluster.build(3)
                                      .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP))
                                      .withTokenSupplier((int node) -> even.token(node == 4 ? 3 : node))
                                      .start());
        try
        {
            setupTrackedKeyspace(cluster);

            IInvokableInstance nodeToBeReplaced = cluster.get(3);
            stopUnchecked(nodeToBeReplaced);

            // run on another thread so a stuck replacement fails the test instead of blocking it
            Future<IInvokableInstance> replacement = executor.submit(() -> replaceHostAndStart(cluster, nodeToBeReplaced));
            IInvokableInstance replacementNode;
            try
            {
                replacementNode = replacement.get(120, TimeUnit.SECONDS);
            }
            catch (TimeoutException e)
            {
                throw new AssertionError("Host replacement did not complete within 120s. Thread state:" + describeStreamingThreads());
            }

            awaitRingJoin(cluster.get(1), replacementNode);
            awaitRingJoin(cluster.get(2), replacementNode);
            awaitRingJoin(replacementNode, cluster.get(1));
            awaitRingJoin(replacementNode, cluster.get(2));
        }
        finally
        {
            executor.shutdownNow();
            // closing a node that is stuck in startup can itself hang, so bound it
            Thread closer = new Thread(cluster::close, "cluster-closer");
            closer.setDaemon(true);
            closer.start();
            closer.join(TimeUnit.SECONDS.toMillis(60));
        }
    }

    /**
     * Reproduces data resurrection during tracked host replacement when background reconciliation
     * pulls already-reconciled mutations before {@code recordFullyReconciledOffsets} runs.
     */
    @Test
    public void testBackgroundReconciliationDoesNotResurrectPurgedDataDuringReplacement() throws Exception
    {
        DelayReconciledOffsetsBB.reset();
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3);
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.with(Feature.NETWORK, Feature.GOSSIP))
                                           .withTokenSupplier(node -> even.token(node == 4 ? 3 : node))
                                           .withInstanceInitializer(DelayReconciledOffsetsBB::install)
                                           .start()))
        {
            cluster.schemaChange(String.format("CREATE KEYSPACE IF NOT EXISTS %s WITH REPLICATION={'class': 'SimpleStrategy', 'replication_factor': 3} AND replication_type='tracked'", KEYSPACE));
            cluster.schemaChange(String.format("CREATE TABLE IF NOT EXISTS %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 1", QUALIFIED_TABLE_NAME));

            // Coordinator A (node 1) writes M1; keep M1 in node 1's active journal segment.
            writeDataToCluster(cluster.coordinator(1), 1, 100);
            awaitFullReconciliation(cluster, 1);

            // Coordinator B (node 2) deletes the partition with tombstone T.
            cluster.coordinator(2).execute(String.format("DELETE FROM %s WHERE k = ?", QUALIFIED_TABLE_NAME),
                                           ConsistencyLevel.QUORUM, 1);
            awaitFullReconciliation(cluster, 2);

            // Flush all nodes, then advance node 2's journal segment so T moves into a static segment.
            flushAllNodes(cluster);
            cluster.get(2).runOnInstance(() -> MutationJournal.instance().advanceSegment());

            // Advance past gc_grace_seconds and compact surviving nodes so T is purged from their SSTables.
            // First forceCompact promotes the reconciled SSTable to repaired (releasing node 2's journal
            // segment reference); second forceCompact runs the actual compaction that purges T.
            Thread.sleep(2500);
            cluster.get(1).forceCompact(KEYSPACE, TABLE);
            cluster.get(2).forceCompact(KEYSPACE, TABLE);
            cluster.get(1).forceCompact(KEYSPACE, TABLE);
            cluster.get(2).forceCompact(KEYSPACE, TABLE);

            // Confirm T was purged from surviving nodes' SSTables.
            Assert.assertEquals(0, liveSSTableCount(cluster.get(1)));
            Assert.assertEquals(0, liveSSTableCount(cluster.get(2)));

            // Wait for node 2's static journal segment to be reclaimed so T is no longer in node 2's journal.
            awaitJournalEmpty(cluster.get(2));

            // Confirm M1 is still in node 1's active journal segment.
            Assert.assertTrue("Expected node 1 journal to still retain M1", journalRecordCount(cluster.get(1)) > 0);

            assertRows(cluster.get(1).executeInternal(String.format("SELECT k, v FROM %s WHERE k = ?", QUALIFIED_TABLE_NAME), 1));
            assertRows(cluster.get(2).executeInternal(String.format("SELECT k, v FROM %s WHERE k = ?", QUALIFIED_TABLE_NAME), 1));

            // Stop victim node (node 3) and replace it.
            // DelayReconciledOffsetsBB holds recordFullyReconciledOffsets on node 4 while
            // BroadcastLogOffsets and background reconciliation run.
            IInvokableInstance victim = cluster.get(3);
            stopUnchecked(victim);

            IInvokableInstance replacementNode = replaceHostAndStart(cluster, victim);

            awaitRingJoin(cluster.get(1), replacementNode);
            awaitRingJoin(cluster.get(2), replacementNode);
            awaitRingJoin(replacementNode, cluster.get(1));
            awaitRingJoin(replacementNode, cluster.get(2));

            // Purged row must not be resurrected on the replacing node.
            Object[][] replacementRows = replacementNode.executeInternal(String.format("SELECT k, v FROM %s WHERE k = ?", QUALIFIED_TABLE_NAME), 1);
            assertThat(replacementRows)
                .as("Deleted and gc_grace-purged row was resurrected on replacement node")
                .isEmpty();

            // Preview repair must report consistent repaired data across all replicas.
            NodeToolResult previewResult = cluster.get(1).nodetoolResult(true, "repair", "--validate", KEYSPACE);
            previewResult.asserts().success();
            assertThat(previewResult.getStdout())
                .as("Preview repair should not report inconsistent repaired data")
                .doesNotContain("Repaired data is inconsistent");
        }
    }

    private static int liveSSTableCount(IInvokableInstance node)
    {
        return node.callOnInstance(() -> org.apache.cassandra.db.Keyspace.open(KEYSPACE)
                                                                         .getColumnFamilyStore(TABLE)
                                                                         .getLiveSSTables()
                                                                         .size());
    }

    private static int journalRecordCount(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            AtomicInteger count = new AtomicInteger();
            try (MutationJournal.Snapshot snapshot = MutationJournal.instance().snapshot())
            {
                snapshot.readAll((segment, position, key, buffer, version) -> count.incrementAndGet());
            }
            return count.get();
        });
    }

    private static void awaitJournalEmpty(IInvokableInstance node) throws InterruptedException
    {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline)
        {
            if (journalRecordCount(node) == 0)
                return;
            Thread.sleep(500);
        }
        Assert.fail("Timed out waiting for journal segment reclamation on " + node + "; remaining records: " + journalRecordCount(node));
    }

    public static class DelayReconciledOffsetsBB
    {
        private static final AtomicBoolean PAUSED_ONCE = new AtomicBoolean(false);

        public static void reset()
        {
            PAUSED_ONCE.set(false);
        }

        public static void install(ClassLoader classLoader, Integer num)
        {
            if (num != 4)
                return;

            new ByteBuddy().rebase(MutationTrackingService.class)
                           .method(named("recordFullyReconciledOffsets"))
                           .intercept(MethodDelegation.to(DelayReconciledOffsetsBB.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void recordFullyReconciledOffsets(@SuperCall Callable<Void> zuper) throws Exception
        {
            if (PAUSED_ONCE.compareAndSet(false, true))
            {
                MutationTrackingService service = MutationTrackingService.instance();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(6);
                while (System.nanoTime() < deadline)
                {
                    service.reconcileForTesting();
                    Thread.sleep(500);
                }
            }
            zuper.call();
        }
    }

    private static String describeStreamingThreads()
    {
        StringBuilder sb = new StringBuilder();
        Thread.getAllStackTraces().forEach((thread, stack) -> {
            String name = thread.getName();
            if (!name.contains("Stream-Deserializer") && !name.equals("main") && !name.equals("replace-node"))
                return;
            sb.append('\n').append(name).append(" [").append(thread.getState()).append(']');
            for (StackTraceElement frame : stack)
                sb.append("\n\tat ").append(frame);
        });
        return sb.toString();
    }

    private void setupTrackedKeyspace(Cluster cluster)
    {
        cluster.schemaChange(String.format("CREATE KEYSPACE IF NOT EXISTS %s WITH REPLICATION={'class': 'SimpleStrategy', 'replication_factor': 3} AND replication_type='tracked'", KEYSPACE));
        cluster.schemaChange(String.format("CREATE TABLE IF NOT EXISTS %s (k int PRIMARY KEY, v int)", QUALIFIED_TABLE_NAME));
    }

    /**
     * Write data using proper coordinator pattern, not direct node access.
     * This ensures replication happens correctly.
     */
    private void writeDataToCluster(Cluster cluster, int key, int value)
    {
        writeDataToCluster(cluster.coordinator(1), key, value);
    }

    private void writeDataToCluster(ICoordinator coordinator, int key, int value)
    {
        // Use coordinator to write with QUORUM - this will replicate properly
        coordinator.execute(String.format("INSERT INTO %s (k, v) VALUES (?, ?)", QUALIFIED_TABLE_NAME), ConsistencyLevel.QUORUM, key, value);
    }

    /**
     * Write multiple keys to establish baseline mutation tracking state
     */
    private void writeDataRange(Cluster cluster, int startKey, int endKey)
    {
        for (int i = startKey; i < endKey; i++)
        {
            writeDataToCluster(cluster, i, i * 10);
        }
    }

    private void flushAllNodes(Cluster cluster)
    {
        for (int i = 1; i <= cluster.size(); i++)
        {
            cluster.get(i).flush(KEYSPACE);
        }
    }

    private void advanceMutationLogSegment(Cluster cluster)
    {
        cluster.stream().filter(node -> !node.isShutdown()).forEach( node -> {
            node.runOnInstance(() -> {
                MutationJournal.instance().advanceSegment();
            });
        });
    }

    private void verifyLocalDataContents(Cluster cluster, int startKey, int endKey)
    {
        // Inline simple iteration over cluster nodes instead of using getAllNodes() helper
        List<IInvokableInstance> nodes = new java.util.ArrayList<>();
        for (int i = 1; i <= cluster.size(); i++)
        {
            nodes.add(cluster.get(i));
        }
        verifyLocalDataContents(Lists.newArrayList(cluster), startKey, endKey);
    }

    private void verifyLocalDataContents(List<IInvokableInstance> nodes, int startKey, int endKey)
    {
        for (int key = startKey; key < endKey; key++)
        {
            int expectedValue = key * 10;
            for (IInvokableInstance node : nodes)
            {
                Object[][] result = node.executeInternal(String.format("SELECT k, v FROM %s WHERE k = ?", QUALIFIED_TABLE_NAME), key);
                assertRows(result, row(key, expectedValue));
            }
        }
    }

    private Set<String> getNodeTokens(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            return metadata.tokenMap.tokens(metadata.myNodeId()).stream()
                          .map(Object::toString)
                          .collect(java.util.stream.Collectors.toSet());
        });
    }
}
