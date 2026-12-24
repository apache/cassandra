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

package org.apache.cassandra.distributed.test.tcm;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.assertj.core.api.Assertions;
import org.awaitility.Awaitility;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class LostCommitReqResTest extends TestBaseImpl
{

    @Test
    public void lostMoveCommitResponseTest() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(
                                             c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                   .set("cms_await_timeout", "1s")
                                                   .set("cms_default_max_retries", "5")
                                                   .set("cms_commit_timeout", "3s")
                                                   .set("cms_commit_retry_initial_delay", "200ms")
                                                   .set("cms_commit_retry_max_delay", "1s"))
                                             .start()))
        {
            // no commit responses
            cluster.filters().verbs(Verb.TCM_COMMIT_RSP.id).from(1).to(2).drop();
            // lost response when committing PrepareMove, fails the nodetool command and halts progress
            cluster.get(2).nodetoolResult("move", "1234").asserts().failure();
            assertMoveFailed(cluster.get(2)); // we should be in MOVE_FAILED state to allow abortmove
            // still no responses, committing CancelInProgressSequence response is lost, but is actually committed
            cluster.get(2).nodetoolResult("abortmove").asserts().failure();
            assertNormal(cluster.get(2)); // and we should be back to normal
            cluster.get(2).nodetoolResult("move", "1234").asserts().failure();
            assertMoveFailed(cluster.get(2));
            // finishing the MSO does not depend on any commit responses, just that ClusterMetadata.current() is up to date, so this is successful;
            cluster.get(2).nodetoolResult("move", "--resume").asserts().success();
            assertNormal(cluster.get(2));
        }
    }

    @Test
    public void lostMoveCommitRequestTest() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(
                                             c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                   .set("cms_await_timeout", "1s")
                                                   .set("cms_default_max_retries", "5")
                                                   .set("cms_commit_timeout", "3s")
                                                   .set("cms_commit_retry_initial_delay", "200ms")
                                                   .set("cms_commit_retry_max_delay", "1s"))
                                             .start()))
        {
            // no commit requests
            cluster.filters().verbs(Verb.TCM_COMMIT_REQ.id).from(2).to(1).drop();
            cluster.get(2).nodetoolResult("move", "1234").asserts().failure();
            // state should be "move failed" since we don't know if the request or response went missing:
            assertMoveFailed(cluster.get(2));
            cluster.filters().reset();
            // abort move should be successful, it only clears the transient state in this case though
            cluster.get(2).nodetoolResult("abortmove").asserts().success();
            assertNormal(cluster.get(2));
            cluster.get(2).nodetoolResult("move", "1234").asserts().success();
            assertNormal(cluster.get(2));
        }
    }

    @Test
    public void lostDecomCommitResponseTest() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(
                                             c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                   .set("cms_await_timeout", "1s")
                                                   .set("cms_default_max_retries", "5")
                                                   .set("cms_commit_timeout", "3s")
                                                   .set("cms_commit_retry_initial_delay", "200ms")
                                                   .set("cms_commit_retry_max_delay", "1s"))
                                             .start()))
        {
            cluster.filters().verbs(Verb.TCM_COMMIT_RSP.id).from(1).to(2).drop();
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().failure();
            assertDecomFailed(cluster.get(2));
            cluster.get(2).nodetoolResult("abortdecommission").asserts().failure();
            assertNormal(cluster.get(2));
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().failure();
            assertDecomFailed(cluster.get(2));
            cluster.get(2).nodetoolResult("decommission").asserts().success();
        }
    }

    @Test
    public void lostDecomCommitRequestTest() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(
                                             c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                   .set("cms_await_timeout", "1s")
                                                   .set("cms_default_max_retries", "5")
                                                   .set("cms_commit_timeout", "3s")
                                                   .set("cms_commit_retry_initial_delay", "200ms")
                                                   .set("cms_commit_retry_max_delay", "1s"))
                                             .start()))
        {
            cluster.filters().verbs(Verb.TCM_COMMIT_REQ.id).from(2).to(1).drop();
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().failure();
            assertDecomFailed(cluster.get(2));
            cluster.filters().reset();
            cluster.get(2).nodetoolResult("abortdecommission").asserts().success();
            assertNormal(cluster.get(2));
            cluster.get(2).nodetoolResult("decommission", "--force").asserts().success();
        }
    }

    @Test
    public void lostSchemaChangeResponseTest() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(2)
                                             .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                               .set("request_timeout", "5s")
                                                               .set("cms_await_timeout", "30s"))
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY) WITH comment = 'initial'"));
            cluster.filters().verbs(Verb.TCM_COMMIT_RSP.id).from(1).to(2).drop();
            ExecutorService executor = Executors.newSingleThreadExecutor();
            try
            {
                Future<?> lost = executor.submit(() -> cluster.coordinator(2).execute(withKeyspace("ALTER TABLE %s.t WITH comment = 'first'"), ConsistencyLevel.ONE));
                Awaitility.await().until(() -> comment(cluster.get(1)).equals("first"));
                cluster.coordinator(1).execute(withKeyspace("ALTER TABLE %s.t WITH comment = 'second'"), ConsistencyLevel.ONE);
                // whether it is reported as failed or not, the change must not be done again over the later one
                Assertions.catchThrowable(() -> lost.get(1, TimeUnit.MINUTES));
                assertTrue(lost.isDone());
            }
            finally
            {
                executor.shutdownNow();
            }
            cluster.filters().reset();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            assertEquals("second", comment(cluster.get(1)));
            assertEquals("second", comment(cluster.get(2)));
        }
    }

    private static String comment(IInvokableInstance i)
    {
        return i.callOnInstance(() -> Schema.instance.getTableMetadata(KEYSPACE, "t").params.comment);
    }

    private static void assertNormal(IInvokableInstance i)
    {
        assertOperationMode(i, StorageService.Mode.NORMAL);
    }

    private static void assertMoveFailed(IInvokableInstance i)
    {
        assertOperationMode(i, StorageService.Mode.MOVE_FAILED);
    }

    private static void assertDecomFailed(IInvokableInstance i)
    {
        assertOperationMode(i, StorageService.Mode.DECOMMISSION_FAILED);
    }

    private static void assertOperationMode(IInvokableInstance i, StorageService.Mode expectedMode)
    {
        String mode = i.callOnInstance(() -> StorageService.instance.operationMode().toString());
        assertEquals(expectedMode.toString(), mode);
    }
}
