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

import org.junit.Test;

import org.apache.cassandra.constraints.ConstraintFuzzModel.ConstrainedColumn;
import org.apache.cassandra.constraints.ConstraintFuzzModel.Placement;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.utils.ByteBufferUtil;

import static accord.utils.Property.qt;

/**
 * Write path property: for a random column type, placement (partition key, clustering, static, regular) and
 * constraint, a write succeeds exactly when the oracle in {@link ConstraintFuzzModel} says the value satisfies the
 * constraint, fails with a message that names the violated constraint otherwise, and leaves nothing behind when it
 * fails. The same holds across INSERT (literal, bound, JSON, with TTL), UPDATE and BATCH, in memtable and in sstable.
 * <p>
 * To replay a failure use the seed printed with the error: {@code qt().withSeed(<seed>).withExamples(1)}.
 */
public class ConstraintsWriteFuzzTest extends ConstraintFuzzTester
{
    private static final int EXAMPLES = 100;
    private static final int WRITES_PER_EXAMPLE = 12;

    @Test
    public void writesSatisfyTheConstraints()
    {
        qt().withExamples(EXAMPLES).check(rs -> {
            Placement placement = Placement.values()[rs.nextInt(Placement.values().length)];
            ConstrainedColumn column = ConstraintFuzzModel.randomLegalColumn(rs, placement);
            writeAndVerify(rs, createFuzzed(rs, placement, column), WRITES_PER_EXAMPLE);
        });
        assertCoverage();
    }

    /** A NOT NULL column has to be written by every INSERT and UPDATE, and cannot be deleted. */
    @Test
    public void notNullIsEnforcedOnUpdateAndDelete() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int NOT NULL, s int static, PRIMARY KEY (pk, ck))");
        execute("INSERT INTO %s (pk, ck, v) VALUES (1, 1, 1)");
        execute("UPDATE %s SET v = 5 WHERE pk = 1 AND ck = 1");
        assertInvalidThrowMessage("has to be specified", InvalidRequestException.class, "UPDATE %s SET s = 1 WHERE pk = 1");
        assertInvalidThrowMessage("can not be set to null", InvalidRequestException.class, "DELETE v FROM %s WHERE pk = 1 AND ck = 1");
        assertInvalidThrowMessage("as it is null", InvalidRequestException.class, "UPDATE %s SET v = null WHERE pk = 1 AND ck = 1");
        assertRows(execute("SELECT pk, ck, v, s FROM %s"), row(1, 1, 5, null));
    }

    /** The unset NOT NULL column also refuses a whole batch, a conditional insert and an unset static column, leaving nothing behind. */
    @Test
    public void unsetNotNullRefusesTheWholeBatchAndConditionalInsert() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int NOT NULL, w int, s int static NOT NULL, PRIMARY KEY (pk, ck))");
        assertInvalidThrowMessage("has to be specified", InvalidRequestException.class,
                                  "BEGIN BATCH "
                                  + "INSERT INTO %s (pk, ck, v, w, s) VALUES (1, 0, 1, 1, 1); "
                                  + "INSERT INTO %<s (pk, ck, v, w, s) VALUES (1, 1, ?, 1, 1); "
                                  + "APPLY BATCH", ByteBufferUtil.UNSET_BYTE_BUFFER);
        assertRows(execute("SELECT pk, ck, v FROM %s"));
        assertInvalidThrowMessage("has to be specified", InvalidRequestException.class,
                                  "INSERT INTO %s (pk, ck, v, w, s) VALUES (2, 0, ?, 1, 1) IF NOT EXISTS", ByteBufferUtil.UNSET_BYTE_BUFFER);
        assertRows(execute("SELECT pk, ck, v FROM %s"));
        // only the static column is unset
        assertInvalidThrowMessage("has to be specified", InvalidRequestException.class,
                                  "UPDATE %s SET v = 1, s = ? WHERE pk = 1 AND ck = 0", ByteBufferUtil.UNSET_BYTE_BUFFER);
        assertRows(execute("SELECT pk, ck, v FROM %s"));
    }
}
