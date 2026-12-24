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
package org.apache.cassandra.tcm.transformations;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.AccordConfig.TransactionalRangeMigration;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.functions.FunctionName;
import org.apache.cassandra.cql3.functions.UDAggregate;
import org.apache.cassandra.cql3.functions.UserFunction;
import org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.consensus.TransactionalMode;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests that applying a schema change from the metadata log gives the schema it was committed with.
 */
public class AlterSchemaTest extends CQLTester
{
    @BeforeClass
    public static void enableDataMasking()
    {
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
    }

    @Test
    public void testAllKindsOfSchemaChanges() throws Throwable
    {
        String ks = createKeyspaceName();
        String ks2 = createKeyspaceName();
        for (String statement : new String[]{
            "CREATE KEYSPACE %1$s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
            "CREATE KEYSPACE %2$s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}",
            "COMMENT ON KEYSPACE %1$s IS 'keyspace'",
            "ALTER KEYSPACE %1$s WITH durable_writes = false",
            "CREATE TYPE %1$s.inner (a int, \"B\" text)",
            "CREATE TYPE %1$s.outer (i frozen<inner>, l frozen<list<int>>)",
            "COMMENT ON TYPE %1$s.outer IS 'type'",
            "COMMENT ON FIELD %1$s.outer.l IS 'field'",
            "CREATE TABLE %1$s.t (k int, c text, s int static, v outer, f frozen<map<int, inner>>, PRIMARY KEY (k, c)) WITH CLUSTERING ORDER BY (c DESC)",
            "ALTER TYPE %1$s.inner ADD c vector<float, 2>",
            "COMMENT ON FIELD %1$s.inner.a IS 'field a'",
            "ALTER TYPE %1$s.inner RENAME a TO z",
            "CREATE FUNCTION %1$s.f(s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s;'",
            "CREATE FUNCTION %1$s.f(v outer) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 1;'",
            "CREATE AGGREGATE %1$s.a(int) SFUNC f STYPE int INITCOND 1",
            "CREATE OR REPLACE FUNCTION %1$s.f(s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return v;'",
            "CREATE AGGREGATE %1$s.b(int) SFUNC f STYPE int INITCOND 1",
            "ALTER TABLE %1$s.t ADD w int MASKED WITH DEFAULT",
            "ALTER TABLE %1$s.t ADD x int",
            "ALTER TABLE %1$s.t DROP x",
            "ALTER TABLE %1$s.t ALTER w MASKED WITH mask_replace(7)",
            "ALTER TABLE %1$s.t WITH comment = 'it''s' AND gc_grace_seconds = 5",
            "COMMENT ON COLUMN %1$s.t.w IS 'column'",
            "CREATE TABLE %1$s.t1 (k int, f frozen<inner>, PRIMARY KEY (k, f))",
            "CREATE MATERIALIZED VIEW %1$s.mv1 AS SELECT * FROM %1$s.t1 WHERE k IS NOT NULL AND f = {z: 1, \"B\": 'it''s'} PRIMARY KEY (f, k)",
            "DROP MATERIALIZED VIEW %1$s.mv1",
            "CREATE TYPE %1$s.\"empty\" (a int)",
            "CREATE TYPE %1$s.with_empty (e 'org.apache.cassandra.db.marshal.EmptyType', u frozen<\"empty\">)",
            "DROP TYPE %1$s.with_empty",
            "DROP TYPE %1$s.\"empty\"",
            "CREATE TYPE %1$s.\"In Ner\" (a int)",
            "CREATE TABLE %1$s.t4 (k int, f frozen<\"In Ner\">, PRIMARY KEY (k, f))",
            "CREATE MATERIALIZED VIEW %1$s.mv2 AS SELECT * FROM %1$s.t4 WHERE k IS NOT NULL AND f = (frozen<\"In Ner\">) {a: 1} PRIMARY KEY (f, k)",
            "DROP MATERIALIZED VIEW %1$s.mv2",
            "DROP TABLE %1$s.t4",
            "DROP TYPE %1$s.\"In Ner\"",
            "DROP TABLE %1$s.t1",
            "CREATE TABLE %2$s.t2 (k int PRIMARY KEY, v int CHECK v > 1)",
            "CREATE TABLE %2$s.t3 LIKE %2$s.t2",
            "ALTER TABLE %2$s.t3 WITH auto_repair = {'FULL_ENABLED': 'false', 'priority': '3'}",
            "CREATE INDEX i ON %2$s.t2 (v) USING 'sai'",
            "DROP INDEX %2$s.i",
            "CREATE MATERIALIZED VIEW %1$s.mv AS SELECT k, c, w FROM %1$s.t WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)",
            "ALTER MATERIALIZED VIEW %1$s.mv WITH comment = 'view'",
            "ALTER TABLE %1$s.t RENAME c TO c2",
            "DROP MATERIALIZED VIEW %1$s.mv",
            "DROP AGGREGATE %1$s.a(int)",
            "DROP AGGREGATE %1$s.b",
            "DROP FUNCTION %1$s.f(outer)",
            "DROP TABLE %1$s.t",
            "DROP FUNCTION %1$s.f",
            "DROP TYPE %1$s.outer",
            "DROP TYPE IF EXISTS %1$s.missing",
            "DROP KEYSPACE %2$s",
            "DROP KEYSPACE %1$s" })
        {
            String cql = String.format(statement, ks, ks2);
            Keyspaces replayed = replay(resolve(cql));
            schemaChange(cql);
            Keyspaces expected = ClusterMetadata.current().schema.getKeyspaces();
            // the ids of new tables are random
            assertEquals(cql, describe(expected, ks, ks2), describe(replayed, ks, ks2));
        }
    }

    @Test
    public void testUserTypeWithEmptyTypeField() throws Throwable
    {
        String type = createType("CREATE TYPE %s (e 'org.apache.cassandra.db.marshal.EmptyType')");
        assertEquals(Schema.instance.getKeyspaceMetadata(KEYSPACE).types.getNullable(ByteBufferUtil.bytes(type)),
                     SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).types.getNullable(ByteBufferUtil.bytes(type)));
    }

    @Test
    public void testViewDefaultsOfCommittingNode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TransactionalMode mode = DatabaseDescriptor.defaultTransactionalMode();
        try
        {
            Transformation.Success committed = executeOnCurrent(String.format("CREATE MATERIALIZED VIEW %1$s.mv AS SELECT * FROM %1$s.%2$s WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)", KEYSPACE, currentTable()));
            DatabaseDescriptor.getRawConfig().accord.default_transactional_mode = mode == TransactionalMode.off ? TransactionalMode.full : TransactionalMode.off;
            assertReplay(committed);
        }
        finally
        {
            DatabaseDescriptor.getRawConfig().accord.default_transactional_mode = mode;
        }
    }

    @Test
    public void testRangeMigrationOfCommittingNode() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        TransactionalRangeMigration migration = DatabaseDescriptor.getTransactionalRangeMigration();
        try
        {
            DatabaseDescriptor.setTransactionalRangeMigration(TransactionalRangeMigration.explicit);
            Transformation.Success committed = executeOnCurrent(String.format("ALTER TABLE %s.%s WITH transactional_mode = 'full'", KEYSPACE, currentTable()));
            Transformation resolved = resolvedBy(committed);
            DatabaseDescriptor.setTransactionalRangeMigration(TransactionalRangeMigration.auto);
            Transformation.Success replayed = resolved.execute(ClusterMetadata.current()).success();
            assertEquals(committed.metadata.consensusMigrationState, replayed.metadata.consensusMigrationState);
        }
        finally
        {
            DatabaseDescriptor.setTransactionalRangeMigration(migration);
        }
    }

    @Test
    public void testReplacedFunctionOfAggregate() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        execute("INSERT INTO %s (k, v) VALUES (1, 7)");
        schemaChange("CREATE FUNCTION " + KEYSPACE + ".replaced(s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s;'");
        schemaChange("CREATE AGGREGATE " + KEYSPACE + ".uses_replaced(int) SFUNC replaced STYPE int INITCOND 1");
        assertRows(execute("SELECT " + KEYSPACE + ".uses_replaced(v) FROM %s"), row(1));

        schemaChange("CREATE OR REPLACE FUNCTION " + KEYSPACE + ".replaced(s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return v;'");
        assertRows(execute("SELECT " + KEYSPACE + ".uses_replaced(v) FROM %s"), row(7));
        assertInvalidMessage("still referenced", "DROP FUNCTION " + KEYSPACE + ".replaced");

        schemaChange("CREATE FUNCTION " + KEYSPACE + ".final_func(s int) CALLED ON NULL INPUT RETURNS ascii LANGUAGE java AS 'return \"a\";'");
        schemaChange("CREATE AGGREGATE " + KEYSPACE + ".uses_final_func(int) SFUNC replaced STYPE int FINALFUNC final_func INITCOND 1");
        assertInvalidMessage("Cannot change the return type", "CREATE OR REPLACE FUNCTION " + KEYSPACE + ".final_func(s int) CALLED ON NULL INPUT RETURNS text LANGUAGE java AS 'return \"a\";'");
    }

    @Test
    public void testDroppedColumnWithMaskFunction() throws Throwable
    {
        schemaChange("CREATE FUNCTION " + KEYSPACE + ".mask(v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 0;'");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int MASKED WITH " + KEYSPACE + ".mask())");
        alterTable("ALTER TABLE %s DROP v");
        schemaChange("DROP FUNCTION " + KEYSPACE + ".mask");
        alterTable("ALTER TABLE %s ADD w int");
        assertRowCount(execute("SELECT w FROM %s"), 0);
    }

    @Test
    public void testTimestampConstraintKeepsItsValue() throws Throwable
    {
        for (String statement : new String[]{ "CREATE TABLE %s.with_check (k int PRIMARY KEY, t timestamp CHECK t > 'now')",
                                              "ALTER TABLE %s.with_check ALTER t CHECK t < 'now'" })
        {
            schemaChange(String.format(statement, KEYSPACE));
            String constraint = checkOf(ClusterMetadata.current().schema.getKeyspaces());
            assertFalse(constraint, constraint.contains("now"));
        }

        AlterSchemaStatement prepared = (AlterSchemaStatement) QueryProcessor.getStatement(String.format("ALTER TABLE %s.with_check ALTER t CHECK t < 'now'", KEYSPACE), ClientState.forInternalCalls());
        prepared.apply(ClusterMetadata.current());
        String first = checkOf(prepared.apply(ClusterMetadata.current()));
        Thread.sleep(5);
        assertNotEquals(first, checkOf(prepared.apply(ClusterMetadata.current())));
    }

    @Test
    public void testFunctionKeysKeepTheTextOfKeywordTypes() throws Throwable
    {
        schemaChange("CREATE TYPE " + KEYSPACE + ".\"count\" (a int)");
        schemaChange("CREATE FUNCTION " + KEYSPACE + ".with_keyword(v \"count\") CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return 1;'");
        assertRows(execute("SELECT argument_types FROM system_schema.functions WHERE keyspace_name = ? AND function_name = 'with_keyword'", KEYSPACE),
                   row(list("count")));
        schemaChange("DROP FUNCTION " + KEYSPACE + ".with_keyword");
        assertRowCount(execute("SELECT argument_types FROM system_schema.functions WHERE keyspace_name = ? AND function_name = 'with_keyword'", KEYSPACE), 0);
    }

    @Test
    public void testSerializeStatement() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        String cql = String.format("ALTER TABLE %s.%s WITH comment = 'a'", KEYSPACE, currentTable());
        AlterSchemaStatement statement = (AlterSchemaStatement) QueryProcessor.getStatement(cql, ClientState.forInternalCalls());
        statement.setCql(cql);
        AlterSchema unresolved = new AlterSchema(statement);
        for (Version version : new Version[]{ Version.V10, Version.V11 })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                AlterSchema.serializer.serialize(unresolved, out, version);
                assertEquals(out.getLength(), AlterSchema.serializer.serializedSize(unresolved, version));
                try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
                {
                    assertEquals("a", AlterSchema.serializer.deserialize(in, version).execute(ClusterMetadata.current()).success()
                                                            .metadata.schema.getTableMetadata(KEYSPACE, currentTable()).params.comment);
                }
            }
        }
    }

    @Test
    public void testLongValues() throws Throwable
    {
        String text = "x".repeat(70000);
        schemaChange("CREATE FUNCTION " + KEYSPACE + ".state(s blob, v int) CALLED ON NULL INPUT RETURNS blob LANGUAGE java AS '/*" + text + "*/ return s;'");
        schemaChange("CREATE AGGREGATE " + KEYSPACE + ".long_initcond(int) SFUNC state STYPE blob INITCOND 0x" + "01".repeat(70000));
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH comment = '" + text + '\'');
        assertEquals(text, currentTableMetadata().params.comment);

        UserFunction aggregate = Schema.instance.getUserFunctions(new FunctionName(KEYSPACE, "long_initcond")).iterator().next();
        assertEquals(70000, ((UDAggregate) aggregate).initialCondition().remaining());

        // as in a snapshot
        KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(KEYSPACE);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            KeyspaceMetadata.serializer.serialize(keyspace, out, NodeVersion.CURRENT_METADATA_VERSION);
            assertEquals(out.getLength(), KeyspaceMetadata.serializer.serializedSize(keyspace, NodeVersion.CURRENT_METADATA_VERSION));
        }
    }

    @Test
    public void testResolvedOnOlderSchemaIsNotCommitted() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        Transformation resolved = resolvedBy(executeOnCurrent(String.format("ALTER TABLE %s.%s WITH comment = 'a'", KEYSPACE, currentTable())));
        alterTable("ALTER TABLE %s ADD w int");
        assertFalse(resolved.eligibleToCommit(ClusterMetadata.current()));
    }

    private AlterSchema current;

    private Transformation.Success executeOnCurrent(String cql)
    {
        AlterSchemaStatement statement = (AlterSchemaStatement) QueryProcessor.getStatement(cql, ClientState.forInternalCalls());
        current = new AlterSchema(statement);
        return current.execute(ClusterMetadata.current()).success();
    }

    private Transformation resolvedBy(Transformation.Success committed) throws Throwable
    {
        Transformation resolved = current.resolve(ClusterMetadata.current(), committed);
        return resolved.kind().fromVersionedBytes(resolved.kind().toVersionedBytes(resolved));
    }

    private void assertReplay(Transformation.Success committed) throws Throwable
    {
        Keyspaces expected = committed.metadata.schema.getKeyspaces();
        assertTrue(Keyspaces.diff(expected, replay(resolvedBy(committed))).isEmpty());
    }

    private Transformation resolve(String cql) throws Throwable
    {
        Transformation.Success committed = executeOnCurrent(cql);
        Transformation resolved = resolvedBy(committed);
        assertTrue(cql, Keyspaces.diff(committed.metadata.schema.getKeyspaces(), replay(resolved)).isEmpty());
        assertTrue(resolved.toString(), resolved.toString().contains(cql.split(" ")[0]));
        return resolved;
    }

    private static String checkOf(Keyspaces keyspaces)
    {
        return keyspaces.getNullable(KEYSPACE).getTableNullable("with_check").getColumn(ByteBufferUtil.bytes("t")).getColumnConstraints().toString();
    }

    private static Keyspaces replay(Transformation resolved)
    {
        return resolved.execute(ClusterMetadata.current()).success().metadata.schema.getKeyspaces();
    }

    private static String describe(Keyspaces keyspaces, String... names)
    {
        StringBuilder sb = new StringBuilder();
        for (String name : names)
        {
            keyspaces.get(name).ifPresent(ks -> {
                sb.append(ks.toCqlString(true, true, false));
                ks.types.sortedStream().forEach(t -> sb.append(t.toCqlString(true, true, false)));
                ks.userFunctions.stream().map(f -> f.toCqlString(true, true, false)).sorted().forEach(sb::append);
                ks.tables.forEach(t -> sb.append(t.toCqlString(true, false, false)));
                ks.views.forEach(v -> sb.append(v.toCqlString(true, false, false)));
            });
        }
        return sb.toString();
    }
}
