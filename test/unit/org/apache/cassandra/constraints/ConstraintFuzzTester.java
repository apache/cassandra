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

package org.apache.cassandra.constraints;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import accord.utils.RandomSource;

import org.apache.cassandra.constraints.ConstraintFuzzModel.Candidate;
import org.apache.cassandra.constraints.ConstraintFuzzModel.CandidateKind;
import org.apache.cassandra.constraints.ConstraintFuzzModel.ConstrainedColumn;
import org.apache.cassandra.constraints.ConstraintFuzzModel.Placement;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeVersion;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Harness shared by the constraint fuzz tests. It owns a table
 * {@code (pk <t>, ck <t>, s <t> static, v <t>, PRIMARY KEY (pk, ck))} in which exactly one column carries the
 * constraints under test, writes candidate values to it in a randomly chosen statement form, and checks both the
 * outcome of the statement and the resulting content of the table against what the model says.
 */
abstract class ConstraintFuzzTester extends CQLTester
{
    static final String PK = "pk";
    static final String CK = "ck";
    static final String STATIC = "s";
    static final String REGULAR = "v";

    /** The statement used to write one candidate. */
    enum Form
    {
        INSERT, INSERT_BIND, INSERT_JSON, INSERT_TTL, UPDATE, BATCH
    }

    /** how much of each kind of write has been made, see {@link #assertCoverage} */
    int acceptedWrites;
    int rejectedWrites;
    int refusedBatchesWithSecondRow;

    /** The property did not pass vacuously: both accepted and refused writes were made, and a refused batch had a valid row to lose. */
    void assertCoverage()
    {
        assertTrue("no write was accepted", acceptedWrites > 0);
        assertTrue("no write was refused", rejectedWrites > 0);
        assertTrue("no refused batch had a second row, atomicity was not checked", refusedBatchesWithSecondRow > 0);
    }

    /** A table with one constrained column. */
    final class Fuzzed
    {
        final String table;
        final String qualified;
        final Placement placement;
        final String create;
        /** the clustering column is ordered DESC */
        boolean descending;
        ConstrainedColumn column;
        int nextId = 1;
        /** keys of PARTITION_KEY candidates already tried: a key cannot be used twice, a rejected value may come back accepted after an ALTER */
        final Set<String> usedKeys = new HashSet<>();
        final List<Expectation> expectations = new ArrayList<>();

        Fuzzed(String table, Placement placement, ConstrainedColumn column, String create)
        {
            this.table = table;
            this.qualified = KEYSPACE + '.' + table;
            this.placement = placement;
            this.column = column;
            this.create = create;
        }

        String columnName()
        {
            switch (placement)
            {
                case PARTITION_KEY: return PK;
                case CLUSTERING: return CK;
                case STATIC: return STATIC;
                default: return REGULAR;
            }
        }
    }

    /** A write that was made, and what the table has to look like because of it. */
    private static final class Expectation
    {
        final Candidate candidate;
        final int id;
        final Form form;
        /** for batches: partition id of the second, always valid, row */
        final int secondId;

        Expectation(Candidate candidate, int id, Form form, int secondId)
        {
            this.candidate = candidate;
            this.id = id;
            this.form = form;
            this.secondId = secondId;
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // Table creation
    // ------------------------------------------------------------------------------------------------------------

    Fuzzed createFuzzed(RandomSource rs, Placement placement, ConstrainedColumn column)
    {
        String[] defs = { PK + " int", CK + " int", STATIC + " int static", REGULAR + " int" };
        switch (placement)
        {
            case PARTITION_KEY: defs[0] = column.definition(PK, false); break;
            case CLUSTERING: defs[1] = column.definition(CK, false); break;
            case STATIC: defs[2] = column.definition(STATIC, true); break;
            default: defs[3] = column.definition(REGULAR, false);
        }
        boolean descending = placement == Placement.CLUSTERING && rs.nextBoolean() && !column.hasLengthOnBlob();
        String create = "CREATE TABLE %s (" + String.join(", ", defs) + ", PRIMARY KEY (" + PK + ", " + CK + "))"
                        + (descending ? " WITH CLUSTERING ORDER BY (" + CK + " DESC)" : "");
        String table = createTable(create);
        Fuzzed fuzzed = new Fuzzed(table, placement, column, create.replace("%s", KEYSPACE + '.' + table));
        fuzzed.descending = descending;
        return fuzzed;
    }

    TableMetadata metadata(Fuzzed t)
    {
        return Schema.instance.getTableMetadata(KEYSPACE, t.table);
    }

    // ------------------------------------------------------------------------------------------------------------
    // Writing and checking
    // ------------------------------------------------------------------------------------------------------------

    /**
     * Writes {@code count} candidates and checks every one, then flushes, compacts and checks everything written so
     * far again, so that the sstables are read as well as the memtable.
     */
    void writeAndVerify(RandomSource rs, Fuzzed t, int count)
    {
        for (Candidate candidate : t.column.candidates(rs, t.columnName(), t.placement, count))
        {
            if (t.placement == Placement.PARTITION_KEY && !t.usedKeys.add(t.column.domain.raw(candidate.value)))
                continue;
            write(rs, t, candidate);
        }
        flush(KEYSPACE, t.table);
        compact(KEYSPACE, t.table);
        for (Expectation expectation : t.expectations)
            verify(t, expectation);
    }

    private void write(RandomSource rs, Fuzzed t, Candidate candidate)
    {
        int id = t.nextId++;
        Form form = pickForm(rs, t, candidate);
        int secondId = 0;
        String statement = null;
        Object[] binds = new Object[0];
        try
        {
            switch (form)
            {
                case INSERT:
                    statement = insert(t, id, candidate, false, "");
                    break;
                case INSERT_TTL:
                    statement = insert(t, id, candidate, false, " USING TTL 3600");
                    break;
                case INSERT_BIND:
                    statement = insert(t, id, candidate, true, "");
                    binds = bindValues(t, id, candidate);
                    break;
                case INSERT_JSON:
                    statement = insertJson(t, id, candidate);
                    break;
                case UPDATE:
                    statement = update(t, id, candidate);
                    break;
                case BATCH:
                    statement = insert(t, id, candidate, false, "");
                    Object valid = t.placement.isKey() ? null : t.column.anyValid(rs, t.columnName());
                    if (valid != null)
                    {
                        // the batch is atomic: the second, valid, row must not be written when the first one is refused
                        secondId = t.nextId++;
                        statement = "BEGIN BATCH " + statement + "; " + insert(t, secondId, t.column.judge(t.columnName(), valid), false, "") + "; APPLY BATCH";
                    }
                    else
                    {
                        statement = "BEGIN BATCH " + statement + "; APPLY BATCH";
                    }
                    break;
                default:
                    throw new AssertionError(form);
            }

            if (candidate.accepted)
            {
                execute(statement, binds);
            }
            else
            {
                try
                {
                    execute(statement, binds);
                    fail("Statement should have been rejected but was accepted");
                }
                catch (InvalidRequestException e)
                {
                    String message = String.valueOf(e.getMessage());
                    assertTrue("Message '" + message + "' does not mention any of " + candidate.violations,
                               candidate.violations.stream().anyMatch(message::contains));
                }
            }
            if (candidate.kind == CandidateKind.VALUE)
            {
                if (candidate.accepted)
                    acceptedWrites++;
                else
                    rejectedWrites++;
            }
            if (secondId != 0 && !candidate.accepted)
                refusedBatchesWithSecondRow++;
            Expectation expectation = new Expectation(candidate, id, form, secondId);
            t.expectations.add(expectation);
            verify(t, expectation);
        }
        catch (Throwable e)
        {
            throw new AssertionError(String.format("Failure writing %s (expected to be %s) with %s%nStatement: %s%nSchema: %s%nConstraint: %s",
                                                   candidate, candidate.accepted ? "accepted" : "rejected", form, statement, t.create, t.column),
                                     e);
        }
    }

    private Form pickForm(RandomSource rs, Fuzzed t, Candidate candidate)
    {
        Form form = Form.values()[rs.nextInt(Form.values().length)];
        // an update that leaves the constrained column alone only means something for NOT NULL, which every statement has to name
        if (form == Form.UPDATE && candidate.kind == CandidateKind.OMIT && !t.column.hasNotNull())
            return Form.INSERT;
        // KnownIssue.CONSTRAINT_NOT_NULL_BYPASSED_BY_UNSET
        if (form == Form.INSERT_JSON && candidate.kind == CandidateKind.OMIT && t.column.hasNotNull())
            return Form.INSERT;
        return form;
    }

    private static String valueLiteral(Fuzzed t, Candidate candidate)
    {
        return candidate.kind == CandidateKind.NULL ? "null" : t.column.domain.literal(candidate.value);
    }

    /** The literal of a column in the statement: the candidate for the constrained column, a plain int for the others. */
    private String slot(Fuzzed t, Candidate candidate, String name, int plain)
    {
        return name.equals(t.columnName()) ? valueLiteral(t, candidate) : Integer.toString(plain);
    }

    private String insert(Fuzzed t, int id, Candidate candidate, boolean bind, String using)
    {
        List<String> columns = new ArrayList<>();
        List<String> values = new ArrayList<>();
        String[] names = { PK, CK, STATIC, REGULAR };
        int[] plain = { id, 0, 0, id };
        for (int i = 0; i < names.length; i++)
        {
            if (names[i].equals(t.columnName()) && candidate.kind == CandidateKind.OMIT)
                continue;
            columns.add(names[i]);
            values.add(bind ? "?" : slot(t, candidate, names[i], plain[i]));
        }
        return "INSERT INTO " + t.qualified + " (" + String.join(", ", columns) + ") VALUES (" + String.join(", ", values) + ')' + using;
    }

    private Object[] bindValues(Fuzzed t, int id, Candidate candidate)
    {
        List<Object> binds = new ArrayList<>();
        String[] names = { PK, CK, STATIC, REGULAR };
        int[] plain = { id, 0, 0, id };
        for (int i = 0; i < names.length; i++)
        {
            if (names[i].equals(t.columnName()))
            {
                if (candidate.kind == CandidateKind.OMIT)
                    continue;
                binds.add(candidate.kind == CandidateKind.NULL ? null : t.column.domain.bytes(candidate.value));
            }
            else
            {
                binds.add(plain[i]);
            }
        }
        return binds.toArray();
    }

    private String insertJson(Fuzzed t, int id, Candidate candidate)
    {
        List<String> fields = new ArrayList<>();
        String[] names = { PK, CK, STATIC, REGULAR };
        int[] plain = { id, 0, 0, id };
        for (int i = 0; i < names.length; i++)
        {
            String json;
            if (names[i].equals(t.columnName()))
            {
                if (candidate.kind == CandidateKind.OMIT)
                    continue;
                json = candidate.kind == CandidateKind.NULL ? "null" : t.column.domain.json(candidate.value);
            }
            else
            {
                json = Integer.toString(plain[i]);
            }
            fields.add(ConstraintFuzzModel.jsonString(names[i]) + ':' + json);
        }
        // columns that are not in the document would be set to null, which a constrained column refuses
        String unset = candidate.kind == CandidateKind.OMIT ? " DEFAULT UNSET" : "";
        return "INSERT INTO " + t.qualified + " JSON " + ConstraintFuzzModel.quote('{' + String.join(",", fields) + '}') + unset;
    }

    private String update(Fuzzed t, int id, Candidate candidate)
    {
        if (candidate.kind == CandidateKind.OMIT)
        {
            // an update of another column
            return t.placement == Placement.STATIC
                   ? "UPDATE " + t.qualified + " SET " + REGULAR + " = " + id + " WHERE " + PK + " = " + id + " AND " + CK + " = 0"
                   : "UPDATE " + t.qualified + " SET " + STATIC + " = " + id + " WHERE " + PK + " = " + id;
        }
        switch (t.placement)
        {
            case REGULAR:
                return "UPDATE " + t.qualified + " SET " + REGULAR + " = " + valueLiteral(t, candidate) + " WHERE " + PK + " = " + id + " AND " + CK + " = 0";
            case STATIC:
                return "UPDATE " + t.qualified + " SET " + STATIC + " = " + valueLiteral(t, candidate) + " WHERE " + PK + " = " + id;
            case PARTITION_KEY:
                return "UPDATE " + t.qualified + " SET " + REGULAR + " = " + id + " WHERE " + PK + " = " + valueLiteral(t, candidate) + " AND " + CK + " = 0";
            default:
                return "UPDATE " + t.qualified + " SET " + REGULAR + " = " + id + " WHERE " + PK + " = " + id + " AND " + CK + " = " + valueLiteral(t, candidate);
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // Reading back
    // ------------------------------------------------------------------------------------------------------------

    private void verify(Fuzzed t, Expectation e)
    {
        Candidate candidate = e.candidate;
        try
        {
            switch (t.placement)
            {
                case PARTITION_KEY:
                    assertCount(t, "SELECT count(*) FROM " + t.qualified + " WHERE " + PK + " = " + valueLiteral(t, candidate), candidate.accepted);
                    break;
                case CLUSTERING:
                    assertCount(t, "SELECT count(*) FROM " + t.qualified + " WHERE " + PK + " = " + e.id + " AND " + CK + " = " + valueLiteral(t, candidate), candidate.accepted);
                    break;
                case STATIC:
                    assertStored(t, candidate, "SELECT " + STATIC + " FROM " + t.qualified + " WHERE " + PK + " = " + e.id, STATIC);
                    break;
                default:
                    assertStored(t, candidate, "SELECT " + REGULAR + " FROM " + t.qualified + " WHERE " + PK + " = " + e.id + " AND " + CK + " = 0", REGULAR);
            }

            if (e.secondId != 0)
                assertCount(t, "SELECT count(*) FROM " + t.qualified + " WHERE " + PK + " = " + e.secondId + " AND " + CK + " = 0", candidate.accepted);
        }
        catch (Throwable throwable)
        {
            throw new AssertionError(String.format("Wrong content after writing %s (expected to be %s) with %s%nSchema: %s%nConstraint: %s",
                                                   candidate, candidate.accepted ? "accepted" : "rejected", e.form, t.create, t.column),
                                     throwable);
        }
    }

    private void assertCount(Fuzzed t, String query, boolean expectPresent)
    {
        UntypedResultSet rows = execute(query);
        assertEquals(query, expectPresent ? 1L : 0L, rows.one().getLong("count"));
    }

    private void assertStored(Fuzzed t, Candidate candidate, String query, String column)
    {
        UntypedResultSet rows = execute(query);
        if (!candidate.accepted)
        {
            assertEquals("A refused write left a row behind: " + query, 0, rows.size());
            return;
        }
        if (candidate.kind == CandidateKind.NULL)
            return; // an unconstrained column set to null: whether anything remains to be read depends on the statement form
        assertTrue("An accepted write is missing: " + query, rows.size() >= 1);
        UntypedResultSet.Row row = rows.one();
        if (candidate.kind == CandidateKind.OMIT)
            assertNull(row.getBytes(column));
        else
            assertEquals(t.column.domain.bytes(candidate.value), row.getBytes(column));
    }

    // ------------------------------------------------------------------------------------------------------------
    // Metadata
    // ------------------------------------------------------------------------------------------------------------

    /** The ClusterMetadata, including the schema with the constraints, must survive a serialization round trip. */
    void assertClusterMetadataSerde() throws IOException
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        DataOutputBuffer out = new DataOutputBuffer((int) ClusterMetadata.serializer.serializedSize(metadata, NodeVersion.CURRENT_METADATA_VERSION));
        ClusterMetadata.serializer.serialize(metadata, out, NodeVersion.CURRENT_METADATA_VERSION);
        try (DataInputBuffer in = new DataInputBuffer(out.buffer(), true))
        {
            ClusterMetadata deserialized = ClusterMetadata.serializer.deserialize(in, NodeVersion.CURRENT_METADATA_VERSION);
            if (!metadata.equals(deserialized))
            {
                metadata.dumpDiff(deserialized);
                fail("ClusterMetadata does not survive a serialization round trip");
            }
        }
    }
}
