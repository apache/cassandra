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

import java.util.List;

import org.junit.Test;

import org.apache.cassandra.constraints.ConstraintFuzzModel.ConstrainedColumn;
import org.apache.cassandra.constraints.ConstraintFuzzModel.Placement;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.constraints.ColumnConstraints;
import org.apache.cassandra.schema.ColumnMetadata;

import static accord.utils.Property.qt;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Lifecycle property: a column keeps obeying its constraints as they are changed with ALTER TABLE ... ALTER ... CHECK,
 * dropped with DROP CHECK and put back, and as the table is copied with CREATE TABLE ... LIKE. Rows written before a
 * change stay as they are, and every write after a change is judged by the constraints that are in force.
 * <p>
 * Each step is a full round of the write-path property of {@link ConstraintsWriteFuzzTest}; after the changes the
 * schema is also checked to survive the serialization of the ClusterMetadata.
 */
public class ConstraintsLifecycleFuzzTest extends ConstraintFuzzTester
{
    private static final int EXAMPLES = 40;
    private static final int WRITES_PER_STEP = 8;

    @Test
    public void constraintsFollowAlterDropAndCopy()
    {
        qt().withExamples(EXAMPLES).check(rs -> {
            Placement placement = Placement.values()[rs.nextInt(Placement.values().length)];
            ConstrainedColumn original = ConstraintFuzzModel.randomLegalColumn(rs, placement);
            Fuzzed t = createFuzzed(rs, placement, original);
            writeAndVerify(rs, t, WRITES_PER_STEP);
            assertDefined(t);

            // ALTER ... CHECK replaces the constraints of the column
            ConstrainedColumn altered;
            do
            {
                altered = ConstraintFuzzModel.alteredColumn(rs, original, placement);
            }
            while (t.descending && altered.hasLengthOnBlob()); // KnownIssue.CONSTRAINT_LENGTH_ON_DESC_BLOB_CLUSTERING
            alter(t, altered);
            assertDefined(t);
            writeAndVerify(rs, t, WRITES_PER_STEP);
            assertClusterMetadataSerde();

            // a copy has the constraints of the original, and enforces them
            String copyName = createTableLike("CREATE TABLE %s LIKE %s", t.table, KEYSPACE, KEYSPACE);
            Fuzzed copy = new Fuzzed(copyName, placement, altered, "CREATE TABLE " + KEYSPACE + '.' + copyName + " LIKE " + t.qualified);
            assertEquals(constraints(t), constraints(copy));
            writeAndVerify(rs, copy, WRITES_PER_STEP);

            // DROP CHECK: whatever the type accepts is accepted
            alter(t, new ConstrainedColumn(original.domain, List.of()));
            assertDefined(t);
            writeAndVerify(rs, t, WRITES_PER_STEP);

            // and the original constraints again
            alter(t, original);
            assertDefined(t);
            writeAndVerify(rs, t, WRITES_PER_STEP);
            assertClusterMetadataSerde();
        });
        assertTrue("no write was accepted", acceptedWrites > 0);
        assertTrue("no write was refused", rejectedWrites > 0);
    }

    /** makes {@code column} the constraints of the column under test: no constraint at all is a DROP CHECK */
    private void alter(Fuzzed t, ConstrainedColumn column)
    {
        String clause = column.checkClause(t.columnName());
        schemaChange("ALTER TABLE " + t.qualified + " ALTER " + t.columnName() + (clause == null ? " DROP CHECK" : " CHECK " + clause));
        t.column = column;
    }

    private ColumnConstraints constraints(Fuzzed t)
    {
        ColumnMetadata column = metadata(t).getColumn(ColumnIdentifier.getInterned(t.columnName(), false));
        assertNotNull(column);
        return column.getColumnConstraints();
    }

    /** the schema has as many constraints on the column as the model says */
    private void assertDefined(Fuzzed t)
    {
        assertEquals(t.column.toString(), t.column.checks.size(), constraints(t).getConstraints().size());
    }
}
