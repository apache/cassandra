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
package org.apache.cassandra.distributed.test.log;

import java.util.HashMap;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.junit.Assert.assertEquals;

/**
 * Tests that all nodes have the same schema when they are configured differently, also after they replay the metadata
 * log at startup.
 */
public class SchemaAcrossConfigurationsTest extends TestBaseImpl
{
    @Test
    public void testSameSchema() throws Exception
    {
        try (Cluster cluster = Cluster.build()
                                      .withRacks(2, 1, 1)
                                      .withConfig(c -> configure(c, c.num() == 1))
                                      .start())
        {
            assertSameSchema(cluster);

            // the first node is the CMS
            for (int coordinator = 1; coordinator <= 2; coordinator++)
            {
                String ks = "ks" + coordinator;
                for (String statement : new String[]{
                    "CREATE KEYSPACE %1$s WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}",
                    "ALTER KEYSPACE %1$s WITH replication = {'class': 'NetworkTopologyStrategy'}",
                    "CREATE KEYSPACE %1$s_simple WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}",
                    "ALTER KEYSPACE %1$s_simple WITH replication = {'class': 'SimpleStrategy'}",
                    "ALTER KEYSPACE %1$s_simple WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}",
                    "CREATE TYPE %1$s.\"int\" (x text)",
                    "CREATE FUNCTION %1$s.\"F\"(v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return v;'",
                    "CREATE FUNCTION %1$s.first(s uuid, v uuid) CALLED ON NULL INPUT RETURNS uuid LANGUAGE java AS 'return s;'",
                    "CREATE FUNCTION %1$s.total(s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s + v;'",
                    "CREATE AGGREGATE %1$s.agg(uuid) SFUNC first STYPE uuid INITCOND uuid()",
                    "CREATE AGGREGATE %1$s.agg2(int) SFUNC total STYPE int INITCOND \"F\"((int) 1)",
                    "CREATE TABLE %1$s.t (k int, c int MASKED WITH %1$s.\"F\"(), v text, u \"int\", PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)",
                    "ALTER TABLE %1$s.t ALTER v MASKED WITH mask_inner(%1$s.\"F\"(1), null)",
                    "ALTER TABLE %1$s.t WITH speculative_retry = '99.99999p' AND auto_repair = {'full_enabled': 'false'}",
                    "CREATE TABLE %1$s.\"true\" (k int PRIMARY KEY, v text) WITH fast_path = {'size': 2, 'dcs': 'datacenter1,datacenter2'}",
                    "CREATE INDEX default_index ON %1$s.\"true\" (v)",
                    "CREATE TABLE %1$s_simple.t2 LIKE %1$s.\"true\"" })
                    cluster.coordinator(coordinator).execute(String.format(statement, ks), ALL);
            }
            // only the first node allows these
            for (String statement : new String[]{
                "CREATE MATERIALIZED VIEW ks1.mv AS SELECT k, c FROM ks1.t WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)",
                "CREATE CUSTOM INDEX idx ON ks1_simple.t2 (v) USING 'org.apache.cassandra.index.sasi.SASIIndex'",
                "CREATE TABLE ks1.compact (k int PRIMARY KEY, v int) WITH COMPACT STORAGE",
                "ALTER TABLE ks1.compact DROP COMPACT STORAGE" })
                cluster.coordinator(1).execute(statement, ALL);
            assertSameSchema(cluster);

            Map<String, String> before = schema(cluster.get(1));
            for (int i = 1; i <= cluster.size(); i++)
            {
                IInvokableInstance node = cluster.get(i);
                node.shutdown().get();
                configure(node.config(), i != 1);
                node.startup();
                assertEquals(before, schema(node));
            }
        }
    }

    @Test
    public void testFunctionsDisabledOnOneNode() throws Exception
    {
        // the first node is the CMS
        for (int disabled = 1; disabled <= 2; disabled++)
        {
            int node = disabled;
            try (Cluster cluster = init(Cluster.build(2)
                                               .withConfig(c -> c.set("user_defined_functions_enabled", c.num() != node)
                                                                 .set("dynamic_data_masking_enabled", true))
                                               .start()))
            {
                for (String statement : new String[]{
                    "CREATE FUNCTION %s.f(v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return v;'",
                    "CREATE FUNCTION %s.total(s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s + v;'",
                    "CREATE AGGREGATE %s.agg(int) SFUNC total STYPE int INITCOND 0",
                    "CREATE TABLE %1$s.t (k int PRIMARY KEY, v int MASKED WITH %1$s.f())" })
                    cluster.coordinator(3 - disabled).execute(withKeyspace(statement), ALL);
                assertSameSchema(cluster);

                // from the log, and then from a snapshot
                restart(cluster.get(disabled));
                assertSameSchema(cluster);
                cluster.get(1).nodetoolResult("cms", "snapshot").asserts().success();
                restart(cluster.get(disabled));
                assertSameSchema(cluster);

                cluster.coordinator(disabled).execute(withKeyspace("CREATE TABLE %s.t2 (k int PRIMARY KEY)"), ALL);
                assertSameSchema(cluster);
            }
        }
    }

    private static void restart(IInvokableInstance node) throws Exception
    {
        node.shutdown().get();
        node.startup();
    }

    private static void configure(IInstanceConfig config, boolean first)
    {
        config.set("user_defined_functions_enabled", true)
              .set("dynamic_data_masking_enabled", true)
              .set("default_keyspace_rf", first ? 1 : 2)
              .set("default_secondary_index", first ? "legacy_local_table" : "sai")
              .set("materialized_views_enabled", first)
              .set("sasi_indexes_enabled", first)
              .set("drop_compact_storage_enabled", first)
              .set("accord.default_transactional_mode", first ? "off" : "full");
    }

    private static void assertSameSchema(Cluster cluster)
    {
        ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
        Map<String, String> expected = schema(cluster.get(1));
        for (IInvokableInstance node : cluster)
            assertEquals(expected, schema(node));
    }

    private static String describe(TableMetadata table)
    {
        StringBuilder sb = new StringBuilder(table.isView() ? "" : table.toCqlString(true, true, false));
        table.columns().forEach(column -> sb.append(column.debugString()));
        table.indexes.forEach(index -> sb.append(index.name).append(index.options));
        return sb.append(table.params.fastPath)
                 .append(table.params.transactionalMode)
                 .append(table.params.autoRepair)
                 .toString();
    }

    private static Map<String, String> schema(IInvokableInstance node)
    {
        return node.callOnInstance(() -> {
            Map<String, String> schema = new HashMap<>();
            ClusterMetadata.current().schema.getKeyspaces().forEach(ks -> {
                schema.put(ks.name, ks.params.toString());
                ks.types.forEach(type -> schema.put("type " + ks.name + '.' + type.getNameAsString(), type.toCqlString(true, true, false)));
                ks.tablesAndViews().forEach(table -> schema.put(ks.name + '.' + table.name, describe(table)));
                ks.views.forEach(view -> schema.put("view " + ks.name + '.' + view.name(), view.toCqlString(true, true, false)));
                ks.userFunctions.forEach(function -> schema.put(ks.name + '.' + function, function.toCqlString(false, true, false)));
            });
            return schema;
        });
    }
}
