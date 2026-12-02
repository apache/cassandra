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

package org.apache.cassandra.distributed.test.tracking;

import java.io.IOException;
import java.util.stream.IntStream;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.replication.MutationTrackingService;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;

public class TrackedCleanupWitnessTest extends TestBaseImpl
{
    private static final int NODES = 3;
    private static final int ROWS = 100;

    private static Cluster cluster;

    @BeforeClass
    public static void setup() throws IOException
    {
        cluster = Cluster.build()
                         .withNodes(NODES)
                         .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(NODES, 1))
                         .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                               .set("hinted_handoff_enabled", false)
                                               .set("transient_replication_enabled", true)
                                               .set("mutation_tracking.background_reconciliation_enabled", false))
                         .start();
        cluster.forEach(() -> MutationTrackingService.instance().pauseActiveReconcilerRegularPriority());
    }

    @AfterClass
    public static void teardown()
    {
        if (cluster != null)
            cluster.close();
    }

    @Test
    public void cleanupUnrepairedWithoutIndex()
    {
        cleanup("cleanup_witness_unrepaired_noindex", false, false);
    }

    @Test
    public void cleanupUnrepairedWithIndex()
    {
        cleanup("cleanup_witness_unrepaired_index", false, true);
    }

    @Test
    public void cleanupRepairedWithoutIndex()
    {
        cleanup("cleanup_witness_repaired_noindex", true, false);
    }

    @Test
    public void cleanupRepairedWithIndex()
    {
        cleanup("cleanup_witness_repaired_index", true, true);
    }

    private static void cleanup(String ks, boolean repaired, boolean indexed)
    {
        cluster.schemaChange(format("CREATE KEYSPACE %s WITH replication = " +
                                    "{'class': 'SimpleStrategy', 'replication_factor': 3} AND replication_type='tracked'", ks));
        cluster.schemaChange(format("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)", ks));
        if (indexed)
            cluster.schemaChange(format("CREATE INDEX ON %s.tbl (v)", ks));
        insertDataAndFlush(ks);

        // Every node is a full replica of everything. Make one replica per range a witness.
        cluster.schemaChange(format("ALTER KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '3/1'}", ks));
        cluster.forEach(i -> {
            if (repaired)
                i.runOnInstance(() -> markRepaired(ks));
            nodetool(i, "cleanup", ks);
        });

        int expected = (repaired ? 2 : 3) * ROWS;
        assertThat(countRows(ks, "SELECT k FROM %s.tbl")).isEqualTo(expected);
        if (indexed) // cleanup must also drop the index entries of the data it removed
            assertThat(IntStream.range(0, ROWS).map(v -> countRows(ks, "SELECT k FROM %s.tbl WHERE v = " + v)).sum()).isEqualTo(expected);
    }

    private static void insertDataAndFlush(String ks)
    {
        for (int i = 0; i < ROWS; i++)
            cluster.coordinator(1).execute(format("INSERT INTO %s.tbl (k, v) VALUES (?, ?)", ks), ConsistencyLevel.ALL, i, i);
        cluster.forEach(i -> i.flush(ks));
    }

    private static int countRows(String ks, String query)
    {
        return IntStream.rangeClosed(1, NODES).map(n -> cluster.get(n).executeInternal(format(query, ks)).length).sum();
    }

    private static void markRepaired(String ks)
    {
        for (SSTableReader sstable : Keyspace.open(ks).getColumnFamilyStore("tbl").getLiveSSTables())
        {
            try
            {
                sstable.mutateRepairedAndReload(1, null);
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }
    }
}
