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

import java.util.ArrayList;
import java.util.List;
import java.util.function.LongFunction;

import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/** Tests the record by record comparison in {@link CursorReadRecords}. */
public class CursorReadRecordsTest
{
    /** Gives {@code count} records, one per call, made by {@code record}. */
    private static CursorReadRecords.RecordSource source(long count, LongFunction<String> record)
    {
        return new CursorReadRecords.RecordSource()
        {
            long i;
            boolean gaveNothing;

            public boolean next(List<String> out)
            {
                if (i == count)
                    return false;
                // Some calls give no record, as a skipped empty row does.
                if (i % 7 == 3 && !gaveNothing)
                {
                    gaveNothing = true;
                    return true;
                }
                gaveNothing = false;
                out.add(record.apply(i++));
                return true;
            }

            public void close()
            {
            }
        };
    }

    private static String record(long i)
    {
        return i % 100 == 0 ? "P key=" + i : "R ck=" + i;
    }

    private static AssertionError compare(CursorReadRecords.RecordSource expected, CursorReadRecords.RecordSource actual) throws Exception
    {
        try
        {
            CursorReadRecords.assertRecordsEqual("sstable", expected, actual, null);
        }
        catch (AssertionError e)
        {
            return e;
        }
        fail("the comparison did not fail");
        return null;
    }

    @Test
    public void equalReadsPassAndAreCollected() throws Exception
    {
        List<String> collected = new ArrayList<>();
        CursorReadRecords.assertRecordsEqual("sstable", source(250, CursorReadRecordsTest::record), source(250, CursorReadRecordsTest::record), collected);
        assertEquals(250, collected.size());
        assertEquals("R ck=249", collected.get(249));
    }

    @Test
    public void reportsTheFirstDifferentRecordAndItsPartition() throws Exception
    {
        AssertionError e = compare(source(250, CursorReadRecordsTest::record),
                                   source(250, i -> i == 142 ? "R ck=wrong" : record(i)));
        String message = e.getMessage();
        assertTrue(message, message.contains("at record 142, after partition header P key=100"));
        assertTrue(message, message.contains("iterator: R ck=142"));
        assertTrue(message, message.contains("cursor:   R ck=wrong"));
        assertTrue(message, message.contains("both:          R ck=141"));
        assertTrue(message, message.contains("iterator next: R ck=143"));
    }

    @Test
    public void reportsARecordThatOnlyTheIteratorGives() throws Exception
    {
        AssertionError e = compare(source(250, CursorReadRecordsTest::record), source(249, CursorReadRecordsTest::record));
        assertTrue(e.getMessage(), e.getMessage().contains("at record 249, after partition header P key=200"));
        assertTrue(e.getMessage(), e.getMessage().contains("cursor:   <missing>"));
    }

    @Test
    public void reportsARecordThatOnlyTheCursorGives() throws Exception
    {
        AssertionError e = compare(source(249, CursorReadRecordsTest::record), source(250, CursorReadRecordsTest::record));
        assertTrue(e.getMessage(), e.getMessage().contains("at record 249, after partition header P key=200"));
        assertTrue(e.getMessage(), e.getMessage().contains("iterator: <missing>"));
        assertTrue(e.getMessage(), e.getMessage().contains("cursor:   R ck=249"));
    }

    @Test
    public void aReadThatFailsAfterTheMismatchDoesNotHideIt() throws Exception
    {
        AssertionError e = compare(source(250, CursorReadRecordsTest::record),
                                   source(250, i -> {
                                       if (i == 142)
                                           return "R ck=wrong";
                                       if (i > 142)
                                           throw new IllegalStateException("corrupt");
                                       return record(i);
                                   }));
        String message = e.getMessage();
        assertTrue(message, message.contains("at record 142, after partition header P key=100"));
        assertTrue(message, message.contains("cursor:   R ck=wrong"));
        assertTrue(message, message.contains("cursor next:   <read failed: java.lang.IllegalStateException: corrupt>"));
        assertTrue(message, message.contains("iterator next: R ck=143"));
    }

    /**
     * Thirty million records of 100 characters each would need several GB to hold.  The comparison
     * must finish in the test heap, as it holds the records of one row at a time.
     */
    @Test
    public void memoryDoesNotGrowWithTheRead() throws Exception
    {
        String padding = "x".repeat(90);
        LongFunction<String> record = i -> record(i) + padding;
        CursorReadRecords.assertRecordsEqual("sstable", source(30_000_000L, record), source(30_000_000L, record), null);
    }
}
