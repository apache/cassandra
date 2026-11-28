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
package org.apache.cassandra.db.commitlog;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableMap;
import com.google.common.util.concurrent.Uninterruptibles;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMRules;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;

/**
 * Since this test depends on byteman rules being setup during initialization, you shouldn't add tests to this class
 */
@RunWith(BMUnitRunner.class)
public class CommitLogAllocatorInterruptTest
{
    private static volatile boolean holdNextDiscard = false;
    private static volatile CommitLogSegment heldSegment;
    private static final CountDownLatch discardStarted = new CountDownLatch(1);
    private static final CountDownLatch releaseDiscard = new CountDownLatch(1);

    public static void holdDiscard(CommitLogSegment segment)
    {
        holdNextDiscard = false;
        heldSegment = segment;
        discardStarted.countDown();
        Uninterruptibles.awaitUninterruptibly(releaseDiscard, 1, TimeUnit.MINUTES);
    }

    @Test
    @BMRules(rules = { @BMRule(name = "Set the interrupt status when the discard of the prepared segment starts",
                               targetClass = "AbstractCommitLogSegmentManager$AllocatorRunnable",
                               targetMethod = "discardAvailableSegmentUninterruptibly",
                               condition = "org.apache.cassandra.db.commitlog.CommitLogAllocatorInterruptTest.holdNextDiscard",
                               action = "Thread.currentThread().interrupt()"),
                       @BMRule(name = "Hold the discard of the prepared segment",
                               targetClass = "CommitLogSegment",
                               targetMethod = "discard",
                               condition = "org.apache.cassandra.db.commitlog.CommitLogAllocatorInterruptTest.holdNextDiscard",
                               action = "org.apache.cassandra.db.commitlog.CommitLogAllocatorInterruptTest.holdDiscard($0)") })
    public void testInterruptDuringDiscard() throws Exception
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setCommitLogCompression(new ParameterizedClass("LZ4Compressor", ImmutableMap.of()));
        DatabaseDescriptor.initializeCommitLogDiskAccessMode();
        SchemaLoader.prepareServer();

        AbstractCommitLogSegmentManager manager = CommitLog.instance.segmentManager;
        manager.awaitManagementTasksCompletion();

        // An interrupt while the allocator waits makes it discard its prepared segment, with another interrupt pending
        holdNextDiscard = true;
        manager.executor.interrupt();
        Assert.assertTrue(discardStarted.await(1, TimeUnit.MINUTES));

        // A second interrupt during the discard waits until the discard ends
        Thread interrupter = new Thread(manager.executor::interrupt);
        try
        {
            interrupter.start();
            Util.spinAssertEquals(Thread.State.BLOCKED, interrupter::getState, 10);
        }
        finally
        {
            releaseDiscard.countDown();
        }
        interrupter.join();
        Util.spinAssertEquals(false, () -> heldSegment.logFile.exists(), 10);
    }
}
