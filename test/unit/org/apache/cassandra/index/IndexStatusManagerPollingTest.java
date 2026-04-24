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

package org.apache.cassandra.index;

import java.util.Date;
import java.util.Map;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;

public class IndexStatusManagerPollingTest extends CQLTester
{
    // A NodeId that no real node uses, standing in for a peer. Polls skip the local node.
    private static final NodeId PEER = new NodeId(99);

    @After
    public void removePeer()
    {
        QueryProcessor.executeInternal(format("DELETE FROM %s.%s WHERE node_id = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                       PEER.id());
        IndexStatusManager.instance.pollForTesting();
    }

    // Once the first poll has loaded the table, a poll with no changes should read only the partition versions.
    @Test
    public void pollWithoutChangesReadsOnlyVersions()
    {
        IndexStatusManager.instance.pollForTesting();

        ColumnFamilyStore table = statusTable();
        long rangeReadsBefore = table.metric.rangeLatency.latency.getCount();
        long partitionReadsBefore = table.metric.readLatency.latency.getCount();
        IndexStatusManager.instance.pollForTesting();
        IndexStatusManager.instance.pollForTesting();
        IndexStatusManager.instance.pollForTesting();

        assertEquals("Each poll should run one DISTINCT scan of the partition versions",
                     3, table.metric.rangeLatency.latency.getCount() - rangeReadsBefore);
        assertEquals("Polls with no changed partitions should not read any partition",
                     0, table.metric.readLatency.latency.getCount() - partitionReadsBefore);
    }

    // A peer whose clock runs behind writes a version that sorts before the one already seen. Pollers compare
    // versions only for equality, so the change is still applied.
    @Test
    public void peerChangeWithOlderVersionIsApplied()
    {
        SystemDistributedKeyspace.updateIndexStatus(PEER, "ks", "idx", Index.Status.BUILD_SUCCEEDED);
        IndexStatusManager.instance.pollForTesting();
        assertEquals(Index.Status.BUILD_SUCCEEDED, peerStatus());

        QueryProcessor.executeInternal(format("UPDATE %s.%s SET status = ?, version = minTimeuuid(?) WHERE node_id = ? AND keyspace_name = ? AND index_name = ?",
                                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                       Index.Status.BUILD_FAILED.toString(), new Date(System.currentTimeMillis() - 60_000), PEER.id(), "ks", "idx");
        IndexStatusManager.instance.pollForTesting();

        assertEquals("The peer's BUILD_FAILED, written with an older version, was not applied", Index.Status.BUILD_FAILED, peerStatus());
    }

    private static Index.Status peerStatus()
    {
        Map<String, Index.Status> statuses = IndexStatusManager.instance.peerIndexStatus.get(PEER);
        return statuses == null ? null : statuses.get("ks.idx");
    }

    private static ColumnFamilyStore statusTable()
    {
        return ColumnFamilyStore.getIfExists(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS);
    }
}
