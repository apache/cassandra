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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.LogAction;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.sai.SAIUtil.waitForIndexQueryable;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertTrue;

public class IndexStatusSingleNodeTest extends TestBaseImpl
{
    private static final String CREATE_KEYSPACE = "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}";
    private static final String CREATE_TABLE = "CREATE TABLE %s.%s (pk text primary key, v1 int, v2 text) " +
                                               "WITH compaction = {'class' : 'SizeTieredCompactionStrategy', 'enabled' : false }";
    private static final String CREATE_INDEX = "CREATE INDEX %s ON %s.%s(%s) USING 'sai'";

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws IOException
    {
        cluster = init(Cluster.build(1).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start());
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void allIndexStatusesQuietWhenInterrupted()
    {
        LogAction logs = cluster.get(1).logs();
        long mark = logs.mark();

        cluster.get(1).runOnInstance(() -> {
            Thread.currentThread().interrupt();
            SystemDistributedKeyspace.allIndexStatuses();
            Thread.interrupted();
        });

        assertTrue("index-status read must not WARN when interrupted",
                logs.grep(mark, "Unable to load index statuses from system table").getResult().isEmpty());
    }

    // system_distributed uses RF max(3, default_keyspace_rf), so QUORUM can't be met on a single node. Status writes
    // fall back to ONE, so the row and its partition version must still be written. This needs a dtest: CQLTester lowers
    // the RF of system_distributed to 1, which hides the QUORUM failure.
    @Test
    public void singleNodeClusterRecordsIndexStatus()
    {
        String ks = "single_node_status_ks";
        String cf = "cf1";
        String index = "cf1_single_node_idx";

        cluster.schemaChange(String.format(CREATE_KEYSPACE, ks, 1));
        cluster.schemaChange(String.format(CREATE_TABLE, ks, cf));
        cluster.schemaChange(String.format(CREATE_INDEX, index, ks, cf, "v1"));
        waitForIndexQueryable(cluster, ks);

        IInvokableInstance node = cluster.get(1);
        // Status writes run on the propagation executor, so wait for the row rather than reading it once.
        await().atMost(30, TimeUnit.SECONDS).until(() -> node.callOnInstance(() -> {
            UntypedResultSet rows = QueryProcessor.executeInternal(String.format("SELECT status, version FROM %s.%s WHERE node_id = ? AND keyspace_name = ? AND index_name = ?",
                                                                                 SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                                                                 SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                                                   ClusterMetadata.current().myNodeId().id(), ks, index);
            return !rows.isEmpty()
                   && Index.Status.BUILD_SUCCEEDED.toString().equals(rows.one().getString("status"))
                   && rows.one().has("version");
        }));

        // The other test here never writes a status, so the whole log, including startup, is this test's to check.
        List<String> failures = node.logs().grep("Unable to write status").getResult();
        assertTrue("Status writes failed on a single-node cluster: " + failures, failures.isEmpty());
    }
}
