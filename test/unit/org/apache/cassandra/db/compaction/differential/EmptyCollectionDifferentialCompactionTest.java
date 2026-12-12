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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.Config.DiskAccessMode;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.compaction.CursorReadRecords;
import org.apache.cassandra.io.sstable.AbstractRowIndexEntry;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Rows that hold an empty collection written at {@code Long.MIN_VALUE + 1}.  The collection deletion at
 * {@code Long.MIN_VALUE} loses to LIVE, so the flush writes the collection with no cells.  If another
 * collection in the row has a real deletion, every collection in the row carries a deletion on disk, and
 * a LIVE one is written as {@code Long.MIN_VALUE}.  The cursor must write the same sstables as the iterator,
 * and count the same source rows.
 */
@RunWith(Parameterized.class)
public class EmptyCollectionDifferentialCompactionTest extends DifferentialCompactionTester
{
    private static final long MIN_PLUS_1 = Long.MIN_VALUE + 1;

    @Parameterized.Parameter
    public String format;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return List.of(new Object[]{ "big" }, new Object[]{ "bti" });
    }

    @Before
    public void selectFormat()
    {
        selectSSTableFormat(format);
    }

    @After
    public void restoreFormat()
    {
        restoreSelectedFormat();
    }

    @Override
    protected boolean compareUnderExceptionAndDisabled()
    {
        return true;
    }

    /** An empty row (no liveness, one collection with no cells) next to the same clustering, with another scale, in a second sstable. */
    @Test
    public void emptyRowWithEqualClusteringInOtherSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck decimal, v int, m map<text, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = prepare();
        for (int i = 0; i < 2; i++)
        {
            for (int pk = 0; pk < 8; pk++)
            {
                if (pk % 2 == i)
                    execute("INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 1000", pk, DifferentialSchemas.decimalValue(1, i), 1);
                else
                    execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = ? AND ck = ?", pk, DifferentialSchemas.decimalValue(1, i));
            }
            flush();
        }
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** An empty row alone in one sstable. */
    @Test
    public void emptyRowSingleSource() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<text, int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = prepare();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 1) USING TIMESTAMP 1000");
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = 0 AND ck = 1");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** m has no cells and a LIVE deletion; m2 has a real deletion, so the row has the complex deletion flag. */
    @Test
    public void liveDeletionNextToRealDeletion() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        writeLiveAndRealDeletion();
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** As above, but m2 is dropped and re-added, so the sstable header has a dropped column. */
    @Test
    public void liveDeletionNextToDroppedAndReaddedCollection() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        writeLiveAndRealDeletion();
        flush();
        alterTable("ALTER TABLE %s DROP m2");
        alterTable("ALTER TABLE %s ADD m2 set<int>");
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** A row with primary key liveness, and an empty m written at MIN+1. */
    @Test
    public void liveDeletionInRowWithLiveness() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1) USING TIMESTAMP 1000");
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = 0 AND ck = 1");
        execute("UPDATE %s USING TIMESTAMP 1000 SET m2 = {} WHERE pk = 0 AND ck = 1");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** Two static collections: sm empty at MIN+1, sm2 empty at 1000. One source. */
    @Test
    public void liveDeletionOnStaticRow() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, sm map<text, int> static, sm2 set<int> static, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = prepare();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 1) USING TIMESTAMP 1000");
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET sm = {} WHERE pk = 0");
        execute("UPDATE %s USING TIMESTAMP 1000 SET sm2 = {} WHERE pk = 0");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /**
     * Two static collections, plus a partition deletion in the same sstable.  One source, but the
     * iterator merges the static row because the partition deletion is not LIVE.
     */
    @Test
    public void liveDeletionOnStaticRowWithPartitionDeletionInSameSSTable() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, sm map<text, int> static, sm2 set<int> static, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = prepare();
        execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = 0");
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 1) USING TIMESTAMP 1000");
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET sm = {} WHERE pk = 0");
        execute("UPDATE %s USING TIMESTAMP 1000 SET sm2 = {} WHERE pk = 0");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** As above, plus a row in a second sstable, so the static rows of two sources merge. */
    @Test
    public void liveDeletionOnStaticRowTwoSources() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, sm map<text, int> static, sm2 set<int> static, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = prepare();
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET sm = {} WHERE pk = 0");
        execute("UPDATE %s USING TIMESTAMP 1000 SET sm2 = {} WHERE pk = 0");
        flush();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 1) USING TIMESTAMP 1000");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** m empty at MIN+1 and m2 empty at 1000, plus a partition deletion in the same sstable.  One source, so the iterator does not merge the row. */
    @Test
    public void liveDeletionWithPartitionDeletionInSameSSTable() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = 0");
        writeLiveAndRealDeletion();
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** m empty at MIN+1 and m2 empty at 1000, plus another row of the partition in a second sstable.  One version of the row, LIVE active deletion. */
    @Test
    public void liveDeletionWithOtherRowInOtherSSTable() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        writeLiveAndRealDeletion();
        flush();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 5, 1) USING TIMESTAMP 1000");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** m empty at MIN+1 and m2 empty at 1000, plus the same row in a second sstable.  Two versions of the row merge. */
    @Test
    public void liveDeletionWithSameRowInOtherSSTable() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        writeLiveAndRealDeletion();
        flush();
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 1, 1) USING TIMESTAMP 1000");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /** m empty at MIN+1 and m2 empty at 1000, plus an older partition deletion in a second sstable.  The iterator merges the row and drops m. */
    @Test
    public void liveDeletionWithPartitionDeletionInOtherSSTable() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        writeLiveAndRealDeletion();
        flush();
        execute("DELETE FROM %s USING TIMESTAMP 1 WHERE pk = 0");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /**
     * A collection deletion below a partition deletion, in one sstable.  The iterator does not merge
     * the row, so nothing clamps the collection deletion against the partition deletion.
     */
    @Test
    public void collectionDeletionBelowPartitionDeletionInSameSSTable() throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        execute("UPDATE %s USING TIMESTAMP 5 SET m = {'a' : 1}, m2 = {1} WHERE pk = 0 AND ck = 1");
        execute("UPDATE %s USING TIMESTAMP 20 SET m = {'b' : 2} WHERE pk = 0 AND ck = 1");
        execute("DELETE FROM %s USING TIMESTAMP 10 WHERE pk = 0");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /**
     * A collection deletion equal to the row deletion, in one sstable.  The iterator does not merge
     * the row, so it keeps the collection deletion.
     */
    @Test
    public void collectionDeletionEqualToRowDeletionSingleSource() throws Throwable
    {
        assertEqualDeletionsMatch(DeletionTime.LIVE, new RangeTombstone[0], EQUAL);
    }

    /** A collection deletion equal to the partition deletion, in one sstable. */
    @Test
    public void collectionDeletionEqualToPartitionDeletionSingleSource() throws Throwable
    {
        assertEqualDeletionsMatch(EQUAL, new RangeTombstone[0], DeletionTime.LIVE);
    }

    /** A collection deletion equal to a range deletion that covers the row, in one sstable. */
    @Test
    public void collectionDeletionEqualToRangeDeletionSingleSource() throws Throwable
    {
        assertEqualDeletionsMatch(DeletionTime.LIVE, new RangeTombstone[]{ DirectSSTableWriter.rangeTombstone(0, 4, EQUAL) }, DeletionTime.LIVE);
    }

    /**
     * The empty row and the LIVE collection deletion in a table with more than 64 columns.  The row
     * header then lists its columns in a different encoding.
     */
    @Test
    public void wideTableEmptyRowAndLiveDeletion() throws Throwable
    {
        StringBuilder columns = new StringBuilder();
        for (int i = 0; i < 70; i++)
            columns.append("v").append(i).append(" int, ");
        createTable("CREATE TABLE %s (pk int, ck int, " + columns + "m map<text, int>, m2 set<int>, PRIMARY KEY (pk, ck))");
        ColumnFamilyStore cfs = prepare();
        execute("INSERT INTO %s (pk, ck, v0, v69) VALUES (0, 0, 1, 1) USING TIMESTAMP 1000");
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = 0 AND ck = 1");
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = 0 AND ck = 2");
        execute("UPDATE %s USING TIMESTAMP 1000 SET m2 = {} WHERE pk = 0 AND ck = 2");
        execute("UPDATE %s USING TIMESTAMP 1000 SET v35 = 1 WHERE pk = 0 AND ck = 3");
        flush();
        execute("INSERT INTO %s (pk, ck, v1) VALUES (0, 1, 1) USING TIMESTAMP 2000");
        flush();
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    /**
     * Rows with no liveness and no complex deletion flag, whose first collection has no cells.  The cursor
     * reads the cell count of that collection to find out if the row is empty.  Row 1 has cells in its
     * second collection, so it is kept.  Row 2 has no cell in any collection, so both paths skip it.  Each
     * case runs in a narrow table and in a table with more than 64 columns.
     */
    @Test
    public void rowWithEmptyFirstCollection() throws Throwable
    {
        for (int extraColumns : new int[]{ 0, 70 })
        {
            StringBuilder columns = new StringBuilder();
            for (int i = 0; i < extraColumns; i++)
                columns.append("v").append(i).append(" int, ");
            createTable("CREATE TABLE %s (pk int, ck int, " + columns + "m map<text, int>, m2 set<int>, PRIMARY KEY (pk, ck))");
            ColumnFamilyStore cfs = prepare();
            execute("UPDATE %s USING TIMESTAMP 1000 SET m2 = m2 + {1} WHERE pk = 0 AND ck = 0");
            execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = 0 AND ck = 1");
            execute("UPDATE %s USING TIMESTAMP 1000 SET m2 = m2 + {2} WHERE pk = 0 AND ck = 1");
            execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {}, m2 = {} WHERE pk = 0 AND ck = 2");
            flush();
            assertCursorMatchesIteratorAcrossGenerations(cfs);
        }
    }

    /**
     * m empty at MIN+1 and m2 empty at 1000, in a row after a row larger than column_index_size.  The
     * compaction with purging drops the deletion of m2, and both paths keep m with a LIVE deletion and no
     * cells.  The row then has no liveness, no deletion and no cells.  Both paths write it and start a row
     * index block at it, but readers skip it as empty, so the index has one block more than a read returns.
     * <p>
     * The tester's strict block count check and extended verify fail on that output, so each path runs on
     * its own table with the same writes, and the test compares the records.  When both paths drop such a
     * column on purge, this test must change to expect no row index and use assertCursorMatchesIterator.
     */
    @Test
    public void purgeLeavesEmptyRowThatStartsRowIndexBlockOnBothPaths() throws Throwable
    {
        long now = FBUtilities.nowInSeconds() + 3600;
        List<String> records = new ArrayList<>();
        for (boolean cursor : new boolean[]{ false, true })
        {
            createTableWithTwoCollections();
            ColumnFamilyStore cfs = prepare();
            execute("INSERT INTO %s (pk, ck, v, m) VALUES (0, 0, 1, ?) USING TIMESTAMP 1000", map("x".repeat(5000), 1));
            execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = 0 AND ck = 1");
            execute("UPDATE %s USING TIMESTAMP 1000 SET m2 = {} WHERE pk = 0 AND ck = 1");
            flush();
            ColumnMetadata m = cfs.metadata().getColumn(ByteBufferUtil.bytes("m"));
            assertTrue("the flush did not write m with a LIVE deletion and no cells",
                       CursorReadRecords.iteratorRecords(cfs.getLiveSSTables().iterator().next())
                                        .contains(CursorReadRecords.complexRecord(m, DeletionTime.LIVE, 0)));
            // without purging, the full comparison holds
            assertCursorMatchesIterator(cfs);

            commitCompaction(cfs, cfs.getLiveSSTables(), cursor, now, () -> now);
            assertEquals(1, cfs.getLiveSSTables().size());
            SSTableReader output = cfs.getLiveSSTables().iterator().next();
            String path = cursor ? "cursor" : "iterator";
            List<String> read = CursorReadRecords.cursorRecordsMatchingIterator(output, false);
            assertEquals("the " + path + " output must hold only the row at ck 0, as readers skip the empty row: " + read,
                         1, read.stream().filter(r -> r.startsWith("R ")).count());
            AbstractRowIndexEntry entry = output.getRowIndexEntry(output.decorateKey(ByteBufferUtil.bytes(0)), SSTableReader.Operator.EQ);
            assertEquals("the " + path + " output must start a row index block at the empty row", 2, entry.blockCount());
            if (cursor)
                assertEquals("the cursor and the iterator wrote different rows", records, read);
            else
                records = read;
        }
    }

    /**
     * The two tests above with disk_access_mode: mmap, so compaction reads the data file through mmap.
     * test/conf sets mmap_index_only, so the other tests read it with standard reads.  With
     * compaction_read_disk_access_mode: auto, compaction uses disk_access_mode.  The sstables are
     * written after the change, so they open with mmap.
     */
    @Test
    public void mmapCompactionRead() throws Throwable
    {
        DiskAccessMode originalDiskAccessMode = DatabaseDescriptor.getDiskAccessMode();
        DiskAccessMode originalCompactionRead = DatabaseDescriptor.getCompactionReadDiskAccessMode();
        DatabaseDescriptor.setDiskAccessMode(DiskAccessMode.mmap);
        DatabaseDescriptor.setCompactionReadDiskAccessMode(DiskAccessMode.mmap);
        try
        {
            liveDeletionNextToRealDeletion();
            rowWithEmptyFirstCollection();
            assertEquals(DiskAccessMode.mmap, getCurrentColumnFamilyStore().getLiveSSTables().iterator().next().ioOptions.defaultDiskAccessMode);
        }
        finally
        {
            DatabaseDescriptor.setDiskAccessMode(originalDiskAccessMode);
            DatabaseDescriptor.setCompactionReadDiskAccessMode(originalCompactionRead);
        }
    }

    /** A deletion at timestamp 10000 with a fixed local deletion time, so two of them are equal. */
    private static final DeletionTime EQUAL = DeletionTime.build(10000, FBUtilities.nowInSeconds());

    /**
     * Writes a collection deletion at {@link #EQUAL} into one sstable, under the given partition deletion,
     * range tombstones and row deletion.  A test passes {@link #EQUAL} for one of them.
     */
    private void assertEqualDeletionsMatch(DeletionTime partitionDeletion, RangeTombstone[] rangeTombstones, DeletionTime rowDeletion) throws Throwable
    {
        createTableWithTwoCollections();
        ColumnFamilyStore cfs = prepare();
        ColumnMetadata m = cfs.metadata().getColumn(ByteBufferUtil.bytes("m"));
        new DirectSSTableWriter(cfs)
            .partition(0, partitionDeletion, rangeTombstones,
                       DirectSSTableWriter.row(1, LivenessInfo.EMPTY, rowDeletion, DirectSSTableWriter.complex(m, EQUAL)))
            .write();
        String record = CursorReadRecords.complexRecord(m, EQUAL, 0);
        assertTrue("the sstable does not hold " + record,
                   CursorReadRecords.iteratorRecords(cfs.getLiveSSTables().iterator().next()).contains(record));
        assertCursorMatchesIteratorAcrossGenerations(cfs);
    }

    private void createTableWithTwoCollections()
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, m map<text, int>, m2 set<int>, PRIMARY KEY (pk, ck))");
    }

    private ColumnFamilyStore prepare()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        return cfs;
    }

    private void writeLiveAndRealDeletion() throws Throwable
    {
        execute("INSERT INTO %s (pk, ck, v) VALUES (0, 0, 1) USING TIMESTAMP 1000");
        execute("UPDATE %s USING TIMESTAMP " + MIN_PLUS_1 + " SET m = {} WHERE pk = 0 AND ck = 1");
        execute("UPDATE %s USING TIMESTAMP 1000 SET m2 = {} WHERE pk = 0 AND ck = 1");
    }
}
