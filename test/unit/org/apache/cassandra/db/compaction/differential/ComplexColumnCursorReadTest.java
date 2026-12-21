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

package org.apache.cassandra.db.compaction.differential;

import java.util.Collection;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CursorReadRecords;
import org.apache.cassandra.io.sstable.PartitionDescriptor;
import org.apache.cassandra.io.sstable.SSTableCursorReader;
import org.apache.cassandra.io.sstable.UnfilteredDescriptor;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataOutputBuffer;

import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_END;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_HEADER_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_VALUE_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.DONE;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.PARTITION_END;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.ROW_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.STATIC_ROW_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.TOMBSTONE_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.UNFILTERED_END;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests how SSTableCursorReader reads multi-cell (complex) columns.
 *
 * Each test reads one sstable with the cursor and with the standard iterator, and compares the two
 * results cell by cell through {@link CursorReadRecords}.
 */
@RunWith(Parameterized.class)
public class ComplexColumnCursorReadTest extends CQLTester
{
    @Parameterized.Parameter
    public String format;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return List.of(new Object[]{ "big" }, new Object[]{ "bti" });
    }

    private SSTableFormat<?, ?> originalFormat;

    @Before
    public void selectFormat()
    {
        originalFormat = DatabaseDescriptor.getSelectedSSTableFormat();
        DatabaseDescriptor.setSelectedSSTableFormat(format);
    }

    @After
    public void restoreFormat()
    {
        DatabaseDescriptor.setSelectedSSTableFormat(originalFormat);
    }

    private void assertCursorReadsMatch() throws Exception
    {
        assertCursorReadsMatch(true);
    }

    private void assertCursorReadsMatch(boolean explicitlyEnablePause) throws Exception
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        flush();
        assertEquals("expected exactly one sstable", 1, cfs.getLiveSSTables().size());
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();

        List<String> records = CursorReadRecords.cursorRecordsMatchingIterator(sstable, explicitlyEnablePause);

        // The scenario must give complex columns and cells that hold a path.
        assertTrue("scenario produced no complex column records",
                   records.stream().anyMatch(r -> r.startsWith("CPLX")));
        assertTrue("scenario produced no path-carrying cells",
                   records.stream().anyMatch(r -> r.startsWith("CELL") && !r.contains("path=-")));
    }

    /**
     * Tests that the bytes a cursor read allocates do not grow with the number of rows.
     *
     * The reader copies every value through one buffer that it reuses, and the cell path buffer
     * grows only a few times.
     *
     * The limit allows for the memory that the test environment itself uses at these data sizes,
     * such as the chunk cache and Ref debug tracking. CursorCompactionAllocationGateTest
     * describes the same effect.
     */
    @Test
    public void complexReadAllocationDoesNotScale() throws Exception
    {
        java.lang.management.ThreadMXBean raw = java.lang.management.ManagementFactory.getThreadMXBean();
        org.junit.Assume.assumeTrue(raw instanceof com.sun.management.ThreadMXBean);
        com.sun.management.ThreadMXBean bean = (com.sun.management.ThreadMXBean) raw;
        if (!bean.isThreadAllocatedMemoryEnabled())
            bean.setThreadAllocatedMemoryEnabled(true);

        long small = measureWalk(bean, 6);
        long big = measureWalk(bean, 60);
        long delta = big - small;
        logger.info("complex cursor read allocation: small={}B big={}B delta={}B", small, big, delta);
        assertTrue(String.format("complex read allocation scales with rows: %,dB -> %,dB (delta %,dB)",
                                 small, big, delta),
                   delta <= 64 * 1024); // measured 4,736B at these sizes; trips at ~+2.7B/cell
    }

    private long measureWalk(com.sun.management.ThreadMXBean bean, int partitions) throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, m map<text, bigint>, v text, PRIMARY KEY (pk, ck)) " +
                    "WITH compression = {'enabled': 'false'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        for (long pk = 0; pk < partitions; pk++)
            for (long ck = 0; ck < 100; ck++)
                execute("INSERT INTO %s (pk, ck, m, v) VALUES (?, ?, ?, ?)",
                        pk, ck, map("k1" + ck, ck, "k2" + ck, pk), "v" + ck);
        flush();
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();

        long best = Long.MAX_VALUE;
        long tid = Thread.currentThread().getId();
        for (int i = 0; i < 5; i++)
        {
            long before = bean.getThreadAllocatedBytes(tid);
            leanWalk(sstable);
            long allocated = bean.getThreadAllocatedBytes(tid) - before;
            if (i >= 2)
                best = Math.min(best, allocated);
        }
        return best;
    }

    /** Pure consumption walk: every cell header + path + value, one reused value buffer. */
    private static void leanWalk(SSTableReader sstable) throws Exception
    {
        try (SSTableCursorReader cursor = new SSTableCursorReader(sstable);
             DataOutputBuffer valueSink = new DataOutputBuffer())
        {
            PartitionDescriptor pHeader = new PartitionDescriptor(sstable.getPartitioner().createReusableKey(0));
            UnfilteredDescriptor rHeader = new UnfilteredDescriptor(sstable.header.clusteringTypes());
            byte[] transfer = new byte[4096];

            int state = cursor.readPartitionHeader(pHeader);
            while (state != DONE)
            {
                while (state != PARTITION_END)
                {
                    switch (state)
                    {
                        case STATIC_ROW_START: state = cursor.readStaticRowHeader(rHeader); break;
                        case ROW_START: state = cursor.readRowHeader(rHeader); break;
                        case TOMBSTONE_START: state = cursor.readTombstoneMarker(rHeader); break;
                        default: throw new IllegalStateException("state " + state);
                    }
                    // The row-header read above selects which cell cursor is active.
                    SSTableCursorReader.CellCursor cc = cursor.cellCursor();
                    while (state != UNFILTERED_END && state != PARTITION_END)
                    {
                        if (state == CELL_END) { state = cursor.continueReading(); continue; }
                        if (state != CELL_HEADER_START) break;
                        state = cursor.readCellHeader();
                        if (cc.producedCell && state == CELL_VALUE_START)
                        {
                            valueSink.clear();
                            state = cursor.copyCellValue(valueSink, transfer);
                        }
                    }
                    if (state == UNFILTERED_END)
                        state = cursor.continueReading();
                }
                state = cursor.continueReading();
                if (state != DONE)
                    state = cursor.readPartitionHeader(pHeader);
            }
        }
    }

    @Test
    public void multiCellCollections() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, m map<text, bigint>, s set<int>, l list<text>, v text, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long pk = 0; pk < 4; pk++)
            for (long ck = 0; ck < 6; ck++)
            {
                execute("INSERT INTO %s (pk, ck, m, s, l, v) VALUES (?, ?, ?, ?, ?, ?)",
                        pk, ck, map("k" + ck, ck, "x", pk), set((int) ck, 42), list("a" + ck, "b"), "v" + ck);
                // An update of one element adds a cell and makes no complex deletion.
                execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = ?", "extra" + ck, ck * 10, pk, ck);
            }
        // An overwrite of the whole collection makes a complex deletion and new cells. The
        // memtable merges them.
        execute("UPDATE %s SET m = ? WHERE pk = ? AND ck = ?", map("only", 1L), 1L, 1L);

        assertCursorReadsMatch();
    }

    /**
     * If one complex column in a row has a deletion, the row writes a deletion for every complex
     * column, and a column without one gets LIVE.  The reader must read that back as LIVE, as the
     * iterator does.
     */
    @Test
    public void liveComplexDeletionBesideDeletedCollection() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, a set<int>, b set<int>, PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        // a is overwritten, which makes a complex deletion; b only gets an element, which makes none
        execute("UPDATE %s SET a = ?, b = b + ? WHERE pk = ? AND ck = ?", set(1), set(2), 1L, 1L);

        assertCursorReadsMatch();
    }

    /**
     * A caller that explicitly enables {@code pauseAtEmptyComplexColumns} still sees the CPLX record
     * of a deletion-only complex column. No production caller does this today — {@code StatefulCursor}
     * relies on the field's default instead, which {@link #deletionOnlyComplexColumnsSurfaceWithoutExplicitPause}
     * pins — but the setter is public API on the raw reader and must keep working for a caller that uses it directly.
     */
    @Test
    public void deletionOnlyComplexColumns() throws Exception
    {
        // The column zz sorts after the columns a and b. If zz holds a deletion and no cells, it
        // is the last column of the row, which tests the path that returns -1.
        createTable("CREATE TABLE %s (pk bigint, ck bigint, a text, b bigint, zz map<text, bigint>, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long ck = 0; ck < 8; ck++)
            execute("INSERT INTO %s (pk, ck, a, b, zz) VALUES (?, ?, ?, ?, ?)", 1L, ck, "a" + ck, ck, map("m" + ck, ck));
        // Delete the collection on some rows, but keep the rows.
        for (long ck = 0; ck < 8; ck += 2)
            execute("DELETE zz FROM %s WHERE pk = ? AND ck = ?", 1L, ck);
        // Make a row that holds the key and the deleted complex column, and nothing else.
        execute("DELETE zz FROM %s WHERE pk = ? AND ck = ?", 1L, 100L);

        assertCursorReadsMatch();
    }

    /**
     * Pins the behavior {@code StatefulCursor} actually relies on: the raw reader's
     * {@code pauseAtEmptyComplexColumns} field defaults to true, so a caller that never touches
     * the setter still sees the CPLX record of a deletion-only complex column. Same scenario as
     * {@link #deletionOnlyComplexColumns}, but without that test's explicit
     * {@code pauseAtEmptyComplexColumns(true)} call. If the default ever regresses to false, this
     * is the test that catches it; {@link #deletionOnlyComplexColumns} would still pass.
     */
    @Test
    public void deletionOnlyComplexColumnsSurfaceWithoutExplicitPause() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, a text, b bigint, zz map<text, bigint>, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long ck = 0; ck < 8; ck++)
            execute("INSERT INTO %s (pk, ck, a, b, zz) VALUES (?, ?, ?, ?, ?)", 1L, ck, "a" + ck, ck, map("m" + ck, ck));
        for (long ck = 0; ck < 8; ck += 2)
            execute("DELETE zz FROM %s WHERE pk = ? AND ck = ?", 1L, ck);
        execute("DELETE zz FROM %s WHERE pk = ? AND ck = ?", 1L, 100L);

        assertCursorReadsMatch(false);
    }

    @Test
    public void multiCellUdtAndStatics() throws Exception
    {
        String udt = createType("CREATE TYPE %s (a int, b text)");
        createTable("CREATE TABLE %s (pk bigint, sm map<text, bigint> static, ck bigint, u " + udt + ", v text, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long pk = 0; pk < 3; pk++)
        {
            execute("UPDATE %s SET sm[?] = ? WHERE pk = ?", "static" + pk, pk, pk);
            for (long ck = 0; ck < 5; ck++)
            {
                execute("INSERT INTO %s (pk, ck, u, v) VALUES (?, ?, {a: ?, b: ?}, ?)", pk, ck, (int) ck, "f" + ck, "v" + ck);
                execute("UPDATE %s SET u.b = ? WHERE pk = ? AND ck = ?", "updated" + ck, pk, ck); // field-level cell
            }
        }

        assertCursorReadsMatch();
    }

    @Test
    public void sparseRowsWithComplex() throws Exception
    {
        createTable("CREATE TABLE %s (pk bigint, ck bigint, a text, m map<text, bigint>, z text, " +
                    "PRIMARY KEY (pk, ck))");
        getCurrentColumnFamilyStore().disableAutoCompaction();

        for (long ck = 0; ck < 12; ck++)
        {
            switch ((int) (ck % 4))
            {
                case 0: execute("INSERT INTO %s (pk, ck, a, m, z) VALUES (?, ?, ?, ?, ?)", 1L, ck, "a", map("k", ck), "z"); break;
                case 1: execute("UPDATE %s SET m[?] = ? WHERE pk = ? AND ck = ?", "only", ck, 1L, ck); break; // complex only
                case 2: execute("INSERT INTO %s (pk, ck, a) VALUES (?, ?, ?)", 1L, ck, "a" + ck); break;      // simple only
                case 3: execute("UPDATE %s SET z = ?, m[?] = ? WHERE pk = ? AND ck = ?", "z" + ck, "k2", ck, 1L, ck); break;
            }
        }

        assertCursorReadsMatch();
    }
}
