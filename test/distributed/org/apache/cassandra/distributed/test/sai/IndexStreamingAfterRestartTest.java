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

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * SSTables loaded at startup must not end up with two components for the same SAI file once an index is built for
 * them, otherwise entire-sstable streaming sends that file twice and the receiver rejects (or corrupts) the sstable.
 */
public class IndexStreamingAfterRestartTest extends TestBaseImpl
{
    @Test
    public void repairAfterRestartAndIndexCreationStreamsSAIComponentsOnce() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP)
                                                             .set("stream_entire_sstables", true))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, a int, b int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX t_a ON %s.t(a) USING 'sai'"));
            SAIUtil.waitForIndexQueryable(cluster, KEYSPACE);

            IInvokableInstance node2 = cluster.get(2);
            node2.executeInternal(withKeyspace("INSERT INTO %s.t (k, a, b) VALUES (1, 1, 1)"));
            node2.flush(KEYSPACE);

            node2.shutdown().get();
            node2.startup();

            // rebuilds the per-sstable SAI components of the sstable loaded at startup
            cluster.schemaChange(withKeyspace("CREATE INDEX t_b ON %s.t(b) USING 'sai'"));
            SAIUtil.waitForIndexQueryable(cluster, KEYSPACE);

            cluster.get(1).nodetoolResult("repair", KEYSPACE, "t", "--full").asserts().success();

            IInvokableInstance node1 = cluster.get(1);
            assertRows(node1.executeInternal(withKeyspace("SELECT k, a, b FROM %s.t WHERE a = 1")), row(1, 1, 1));
            assertRows(node1.executeInternal(withKeyspace("SELECT k, a, b FROM %s.t WHERE b = 1")), row(1, 1, 1));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, a, b FROM %s.t WHERE b = 1"), ConsistencyLevel.ALL),
                       row(1, 1, 1));

            assertThat(node2.callOnInstance(() -> duplicateComponentNames(KEYSPACE, "t"))).isEmpty();
        }
    }

    private static List<String> duplicateComponentNames(String keyspace, String table)
    {
        ColumnFamilyStore cfs = Keyspace.open(keyspace).getColumnFamilyStore(table);
        List<String> duplicates = new ArrayList<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            Set<String> names = new HashSet<>();
            for (Component component : sstable.getComponents())
                if (!names.add(component.name))
                    duplicates.add(sstable.descriptor + ": " + component.name + ", " + component.type);
        }
        return duplicates.stream().sorted().collect(Collectors.toList());
    }
}
