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
import java.util.UUID;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.schema.SystemDistributedKeyspace.NodeIndexStatuses;
import org.apache.cassandra.tcm.membership.NodeId;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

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

    // A version older than the one already applied is taken to come from a replica that missed later writes, e.g. one
    // read at ONE. Pollers must not go back to it.
    @Test
    public void peerChangeWithOlderVersionIsIgnored()
    {
        SystemDistributedKeyspace.updateIndexStatus(PEER, "ks", "idx", Index.Status.BUILD_SUCCEEDED);
        IndexStatusManager.instance.pollForTesting();
        assertEquals(Index.Status.BUILD_SUCCEEDED, peerStatus());

        QueryProcessor.executeInternal(format("UPDATE %s.%s SET status = ?, version = minTimeuuid(?) WHERE node_id = ? AND keyspace_name = ? AND index_name = ?",
                                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                       Index.Status.BUILD_FAILED.toString(), new Date(System.currentTimeMillis() - 60_000), PEER.id(), "ks", "idx");
        IndexStatusManager.instance.pollForTesting();

        assertEquals("A status with an older version replaced a newer one", Index.Status.BUILD_SUCCEEDED, peerStatus());
    }

    @Test
    public void statusWriteBumpsPartitionVersion()
    {
        SystemDistributedKeyspace.updateIndexStatus(PEER, "ks", "idx", Index.Status.FULL_REBUILD_STARTED);
        UUID first = SystemDistributedKeyspace.readIndexStatusVersions().get(PEER);
        assertNotNull(first);

        SystemDistributedKeyspace.updateIndexStatus(PEER, "ks", "idx", Index.Status.BUILD_SUCCEEDED);
        NodeIndexStatuses read = SystemDistributedKeyspace.readNodeIndexStatuses(PEER);
        assertNotEquals(first, read.version);
        assertEquals(read.version, SystemDistributedKeyspace.readIndexStatusVersions().get(PEER));
        assertEquals(Index.Status.BUILD_SUCCEEDED, read.statuses.get("ks.idx"));
    }

    @Test
    public void dropRemovesRowAndBumpsPartitionVersion()
    {
        SystemDistributedKeyspace.updateIndexStatus(PEER, "ks", "idx", Index.Status.BUILD_SUCCEEDED);
        UUID before = SystemDistributedKeyspace.readNodeIndexStatuses(PEER).version;

        SystemDistributedKeyspace.setIndexRemoved(PEER, "ks", "idx");

        // The partition keeps only its static version, which reads as one row with null clustering columns.
        NodeIndexStatuses after = SystemDistributedKeyspace.readNodeIndexStatuses(PEER);
        assertTrue(after.statuses.isEmpty());
        assertNotNull(after.version);
        assertNotEquals(before, after.version);
    }

    @Test
    public void unknownStatusIsSkipped()
    {
        SystemDistributedKeyspace.updateIndexStatus(PEER, "ks", "known", Index.Status.BUILD_SUCCEEDED);
        QueryProcessor.executeInternal(format("UPDATE %s.%s SET status = ? WHERE node_id = ? AND keyspace_name = ? AND index_name = ?",
                                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS),
                                       "NOT_A_STATUS", PEER.id(), "ks", "unknown");

        NodeIndexStatuses read = SystemDistributedKeyspace.readNodeIndexStatuses(PEER);
        assertEquals(1, read.statuses.size());
        assertEquals(Index.Status.BUILD_SUCCEEDED, read.statuses.get("ks.known"));
        assertEquals(read.statuses, SystemDistributedKeyspace.readAllIndexStatuses().get(PEER).statuses);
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
