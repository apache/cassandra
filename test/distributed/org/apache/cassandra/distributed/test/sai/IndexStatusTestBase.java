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

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.awaitility.Awaitility.await;

public abstract class IndexStatusTestBase extends TestBaseImpl
{
    protected static final String STATUS_TABLE = SchemaConstants.DISTRIBUTED_KEYSPACE_NAME + '.' + SystemDistributedKeyspace.INDEX_BUILD_STATUS;
    protected static final String CREATE_KEYSPACE = "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': %d}";
    protected static final String CREATE_INDEX = "CREATE INDEX %s ON %s.%s(%s) USING 'sai'";

    protected static int nodeId(Cluster cluster, int node)
    {
        return cluster.get(node).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
    }

    /**
     * @return the status of an index on {@code replica} as {@code observer} sees it, or {@link Index.Status#UNKNOWN}
     *         if the index is not in the observer's schema
     */
    protected static Index.Status statusOf(Cluster cluster, int observer, int replica, String ks, String index)
    {
        InetSocketAddress address = cluster.get(replica).broadcastAddress();
        String status = cluster.get(observer).callOnInstance(() -> {
            KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(ks);
            if (keyspace == null || !keyspace.findIndexedTable(index).isPresent())
                return Index.Status.UNKNOWN.name();
            return IndexStatusManager.instance.getIndexStatus(InetAddressAndPort.getByAddress(address), ks, index).name();
        });
        return Index.Status.valueOf(status);
    }

    protected static void awaitStatus(Cluster cluster, int observer, int replica, String ks, String index, Index.Status status)
    {
        await().atMost(5, TimeUnit.SECONDS).until(() -> statusOf(cluster, observer, replica, ks, index) == status);
    }

    protected static void markIndexFailed(IInvokableInstance node, String ks, String table, String index)
    {
        node.runOnInstance(() -> {
            SecondaryIndexManager sim = indexManager(ks, table);
            sim.makeIndexNonQueryable(sim.getIndexByName(index), Index.Status.BUILD_FAILED);
        });
    }

    protected static void markIndexQueryable(IInvokableInstance node, String ks, String table, String index)
    {
        node.runOnInstance(() -> {
            SecondaryIndexManager sim = indexManager(ks, table);
            sim.makeIndexQueryable(sim.getIndexByName(index), Index.Status.BUILD_SUCCEEDED);
        });
    }

    protected static void markIndexBuilding(IInvokableInstance node, String ks, String table, String index)
    {
        node.runOnInstance(() -> {
            SecondaryIndexManager sim = indexManager(ks, table);
            sim.markIndexesBuilding(Collections.singleton(sim.getIndexByName(index)), true, false);
        });
    }

    protected static void poll(IInvokableInstance node)
    {
        node.runOnInstance(() -> IndexStatusManager.instance.pollForTesting());
    }

    private static SecondaryIndexManager indexManager(String ks, String table)
    {
        return Schema.instance.getKeyspaceInstance(ks).getColumnFamilyStore(table).indexManager;
    }
}
