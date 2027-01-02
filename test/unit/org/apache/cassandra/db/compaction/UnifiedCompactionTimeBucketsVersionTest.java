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


package org.apache.cassandra.db.compaction;

import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.transformations.Register;
import org.apache.cassandra.utils.CassandraVersion;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Tests that schema changes can only introduce time-driven levels of the unified compaction strategy once all nodes
 * run 7.0 or later.
 */
public class UnifiedCompactionTimeBucketsVersionTest extends CQLTester
{
    private static final String TIME_BUCKETS = "{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4 until 1d; L10 every 1d'}";
    private static final String NO_TIME_BUCKETS = "{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4'}";
    private static final NodeVersion OLD_VERSION = new NodeVersion(new CassandraVersion("6.0.1"), NodeVersion.CURRENT_METADATA_VERSION);

    @BeforeClass
    public static void setUpClass()
    {
        // Shadows CQLTester::setUpClass so that the directory can be set up as a mixed-version cluster.
        prePrepareServer();
        DatabaseDescriptor.getRawConfig().default_compaction = new ParameterizedClass("UnifiedCompactionStrategy",
                                                                                      Map.of("scaling_parameters", "T4 until 1d; L10"));
        ServerTestUtils.prepareServerNoRegister();
        ServerTestUtils.markCMS(); // CQLTester::afterTest resets the CMS and ClusterMetadata to this state
    }

    private static void registerNode(String address, NodeVersion version)
    {
        ClusterMetadataService.instance().commit(new Register(new NodeAddresses(InetAddressAndPort.getByNameUnchecked(address)),
                                                              new Location("dc1", "rack1"),
                                                              version));
    }

    /**
     * Creates, while all nodes are current, a table with and one without time buckets, and a view without.
     */
    private static void createSchema()
    {
        registerNode("127.0.0.20", NodeVersion.CURRENT);
        schemaChange(cql("CREATE TABLE %s.bucketed (id int PRIMARY KEY, v int) WITH compaction = " + TIME_BUCKETS));
        schemaChange(cql("CREATE TABLE %s.plain (id int PRIMARY KEY, v int) WITH compaction = " + NO_TIME_BUCKETS));
        schemaChange(cql("CREATE MATERIALIZED VIEW %s.plain_view AS SELECT * FROM %s.plain " +
                         "WHERE id IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, id) WITH compaction = " + NO_TIME_BUCKETS));
    }

    private static String cql(String query)
    {
        return query.replace("%s", KEYSPACE);
    }

    private static final String[] INTRODUCING_TIME_BUCKETS = new String[]{
        "CREATE TABLE %s.created (id int PRIMARY KEY) WITH compaction = " + TIME_BUCKETS,
        "CREATE TABLE %s.created_with_default (id int PRIMARY KEY)",
        "CREATE TABLE %s.liked_with_buckets LIKE %s.plain WITH compaction = " + TIME_BUCKETS,
        "CREATE MATERIALIZED VIEW %s.bucketed_view AS SELECT * FROM %s.plain " +
        "WHERE id IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, id) WITH compaction = " + TIME_BUCKETS,
        "ALTER MATERIALIZED VIEW %s.plain_view WITH compaction = " + TIME_BUCKETS,
        "ALTER TABLE %s.plain WITH compaction = " + TIME_BUCKETS
    };

    private static final String[] NOT_INTRODUCING_TIME_BUCKETS = new String[]{
        "CREATE TABLE %s.created_plain (id int PRIMARY KEY) WITH compaction = " + NO_TIME_BUCKETS,
        "ALTER TABLE %s.bucketed WITH gc_grace_seconds = 1000",
        "ALTER TABLE %s.bucketed ADD w int",
        "ALTER TABLE %s.bucketed WITH compaction = " + NO_TIME_BUCKETS
    };

    @Test
    public void testRejectedWithOlderNodes()
    {
        createSchema();
        registerNode("127.0.0.10", OLD_VERSION);
        assertEquals(OLD_VERSION, ClusterMetadata.current().directory.clusterMinVersion);

        for (String query : INTRODUCING_TIME_BUCKETS)
        {
            assertThatThrownBy(() -> schemaChange(cql(query)))
            .describedAs(query)
            .hasStackTraceContaining("Transformation rejected, can't commit");
        }

        for (String query : NOT_INTRODUCING_TIME_BUCKETS)
            schemaChange(cql(query));
    }
}
