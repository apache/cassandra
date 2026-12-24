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

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.tcm.Transformation;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class AccordDropTableTest extends AccordDropTableBase
{
    @Test
    public void dropTable() throws IOException
    {
        int examples = 5;
        int steps = 5;
        try (Cluster cluster = Cluster.build(3)
                                      .withoutVNodes()
                                      .withConfig(c -> c.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                                       .set("accord.shard_durability_target_splits", 4)
                                                       .set("auto_snapshot", false))
                                      .start())
        {
            fixDistributedSchemas(cluster);
            init(cluster);
            for (int i = 0; i < examples; i++)
            {
                int j = 0;
                try
                {
                    addChaos(cluster, i);
                    TableId id = createTable(cluster);
                    for (j = 0; j < steps; j++)
                        doTxn(cluster, j);
                    dropTable(cluster);
                    validateAccord(cluster, id);
                }
                catch (Throwable t)
                {
                    throw new AssertionError("Error at example " + i + ", " + j, t);
                }
            }
        }
    }

    /**
     * The coordinator only learns that the table uses Accord when it submits the statement.
     */
    @Test
    public void dropTableThatWasReplacedWithAccordTable() throws IOException
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withoutVNodes()
                                      .withConfig(c -> c.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)
                                                       .set("auto_snapshot", false))
                                      .start())
        {
            fixDistributedSchemas(cluster);
            init(cluster);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl(pk int PRIMARY KEY, v int)"));

            cluster.filters().allVerbs().to(2).drop();
            cluster.coordinator(1).execute(withKeyspace("DROP TABLE %s.tbl"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.tbl(pk int PRIMARY KEY, v int) WITH transactional_mode = 'full'"), ConsistencyLevel.ALL);
            cluster.filters().reset();

            cluster.coordinator(2).execute(withKeyspace("DROP TABLE %s.tbl"), ConsistencyLevel.ALL);
            String kind = Transformation.Kind.PREPARE_DROP_ACCORD_TABLE.toString();
            assertRows(cluster.get(1).executeInternal("SELECT kind FROM system_views.cluster_metadata_log WHERE kind = ? ALLOW FILTERING", kind), row(kind));
        }
    }
}
