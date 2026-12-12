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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneBoundMarker;
import org.apache.cassandra.db.rows.RangeTombstoneBoundaryMarker;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableCursorReader;
import org.apache.cassandra.io.sstable.UnfilteredDescriptor;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableReader.PartitionPositionBounds;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Hex;

import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_END;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_HEADER_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.CELL_VALUE_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.DONE;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.PARTITION_END;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.ROW_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.STATIC_ROW_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.TOMBSTONE_START;
import static org.apache.cassandra.io.sstable.SSTableCursorReader.State.UNFILTERED_END;
import static org.junit.Assert.fail;

/**
 * Reads one sstable with the iterator scanner and with a {@link StatefulCursor}, and makes the same
 * text records from each.  The check proves that the cursor reader sees what is on disk.  It does
 * not decide whether compaction keeps or drops a row: the compaction differential decides that.
 * <p>
 * The records, in file order:
 * <pre>
 *   P key=&lt;hex&gt; del=&lt;ts&gt;,&lt;ldt&gt;                                     a partition
 *   SR live=&lt;ts&gt;,&lt;ttl&gt;,&lt;ldt&gt; del=&lt;ts&gt;,&lt;ldt&gt;                            a static row that is not empty
 *   R ck=&lt;hex:...&gt; live=&lt;ts&gt;,&lt;ttl&gt;,&lt;ldt&gt; del=&lt;ts&gt;,&lt;ldt&gt;[ shadowable]     a row
 *   TM &lt;kind&gt; ck=&lt;hex:...&gt; del=&lt;ts&gt;,&lt;ldt&gt;[ open=&lt;ts&gt;,&lt;ldt&gt;]          a range tombstone marker
 *   CPLX &lt;col&gt; del=&lt;ts&gt;,&lt;ldt&gt; n=&lt;count&gt;                                the header of a complex column
 *   CELL &lt;col&gt; path=&lt;hex|-&gt; live=&lt;ts&gt;,&lt;ttl&gt;,&lt;ldt&gt; v=&lt;hex&gt;             one cell
 * </pre>
 * A CPLX record is made for a complex column that has no cells as well.  Cell values are the bytes
 * that go to disk: the cursor writes a vint length before a value of variable length, and the
 * iterator side writes the same format through {@code AbstractType.writeValue}.
 */
public final class CursorReadRecords
{
    private CursorReadRecords()
    {
    }

    /**
     * Fails with the first record that differs between the iterator and the cursor read of the sstable.
     * Both reads advance together and the comparison holds the records of one row at a time, so the
     * memory does not grow with the size of the sstable.
     */
    public static void assertCursorReadMatchesIterator(SSTableReader sstable) throws IOException
    {
        compare(sstable, sstable.getScanner(), null, false, null);
    }

    /**
     * As {@link #assertCursorReadMatchesIterator(SSTableReader)}, and keeps the records, for small sstables.
     * @param explicitlyEnablePause calls {@code pauseAtEmptyComplexColumns(true)} before the read.
     *                              With false, the reader runs with its default, as compaction does.
     * @return the cursor records, which equal the iterator records
     */
    public static List<String> cursorRecordsMatchingIterator(SSTableReader sstable, boolean explicitlyEnablePause) throws IOException
    {
        List<String> records = new ArrayList<>();
        compare(sstable, sstable.getScanner(), null, explicitlyEnablePause, records);
        return records;
    }

    /**
     * Reads only the partitions in {@code ranges}: the iterator through {@code getScanner(ranges)}, and
     * the cursor through the position bounds of the same ranges, as compaction reads a subrange.
     * @return the cursor records, which equal the iterator records
     */
    public static List<String> cursorRecordsMatchingIterator(SSTableReader sstable, Collection<Range<Token>> ranges) throws IOException
    {
        List<String> records = new ArrayList<>();
        compare(sstable, sstable.getScanner(ranges), sstable.getPositionsForRanges(ranges), false, records);
        return records;
    }

    /** @param bounds the segments the cursor reads, or null for the whole sstable */
    private static void compare(SSTableReader sstable, ISSTableScanner scanner, Collection<PartitionPositionBounds> bounds,
                                boolean explicitlyEnablePause, List<String> collect) throws IOException
    {
        try (RecordSource expected = new IteratorRecordSource(scanner);
             RecordSource actual = new CursorRecordSource(sstable, bounds, explicitlyEnablePause))
        {
            assertRecordsEqual(sstable.descriptor.toString(), expected, actual, collect);
        }
    }

    /** The records from the iterator scanner. */
    public static List<String> iteratorRecords(SSTableReader sstable) throws IOException
    {
        List<String> records = new ArrayList<>();
        try (RecordSource source = new IteratorRecordSource(sstable.getScanner()))
        {
            while (source.next(records))
            {
            }
        }
        return records;
    }

    /** Gives the records of one read: a partition header with its static row, or one row or marker, at a time. */
    interface RecordSource extends AutoCloseable
    {
        /** Adds the next records to {@code out}, which can be none.  False once the read has ended. */
        boolean next(List<String> out) throws IOException;

        @Override
        void close() throws IOException;
    }

    /** The number of records shown before and after the first mismatch. */
    private static final int CONTEXT = 3;

    /**
     * Compares the two reads record by record, and fails at the first record that differs.
     * @param collect gets the matched records; null to keep none
     */
    static void assertRecordsEqual(String sstable, RecordSource expected, RecordSource actual, List<String> collect) throws IOException
    {
        RecordQueue iterator = new RecordQueue(expected);
        RecordQueue cursor = new RecordQueue(actual);
        ArrayDeque<String> before = new ArrayDeque<>(CONTEXT);
        // The last partition header that both reads gave.
        String partition = "<none>";
        for (long i = 0; ; i++)
        {
            String e = iterator.poll();
            String a = cursor.poll();
            if (e == null && a == null)
                return;
            if (e == null || !e.equals(a))
                fail(String.format("the cursor read of %s differs from the iterator read at record %d, after partition header %s:%n" +
                                   "  iterator: %s%n  cursor:   %s%n  context:%s",
                                   sstable, i, partition, e == null ? "<missing>" : e, a == null ? "<missing>" : a,
                                   context(before, iterator, cursor)));
            if (e.startsWith("P "))
                partition = e;
            if (before.size() == CONTEXT)
                before.removeFirst();
            before.addLast(e);
            if (collect != null)
                collect.add(a);
        }
    }

    private static String context(ArrayDeque<String> before, RecordQueue iterator, RecordQueue cursor)
    {
        StringBuilder sb = new StringBuilder();
        for (String record : before)
            sb.append(String.format("%n    both:          %s", record));
        appendNext(sb, "iterator next: ", iterator);
        appendNext(sb, "cursor next:   ", cursor);
        return sb.toString();
    }

    /** Adds up to {@link #CONTEXT} more records of one read.  A read that fails here, for example on the corrupt data that caused the mismatch, must not hide the mismatch. */
    private static void appendNext(StringBuilder sb, String label, RecordQueue records)
    {
        for (int j = 0; j < CONTEXT; j++)
        {
            String record;
            try
            {
                record = records.poll();
            }
            catch (Throwable t)
            {
                sb.append(String.format("%n    %s<read failed: %s>", label, t));
                return;
            }
            if (record == null)
                return;
            sb.append(String.format("%n    %s%s", label, record));
        }
    }

    /** Takes the records of a {@link RecordSource} one at a time. */
    private static final class RecordQueue
    {
        private final RecordSource source;
        private final List<String> buffer = new ArrayList<>();
        private int position;
        private boolean ended;

        RecordQueue(RecordSource source)
        {
            this.source = source;
        }

        /** The next record, or null when the read has ended. */
        String poll() throws IOException
        {
            while (position == buffer.size())
            {
                if (ended)
                    return null;
                buffer.clear();
                position = 0;
                ended = !source.next(buffer);
            }
            return buffer.get(position++);
        }
    }

    private static final class IteratorRecordSource implements RecordSource
    {
        private final ISSTableScanner scanner;
        private final DataOutputBuffer value = new DataOutputBuffer();
        private UnfilteredRowIterator partition;

        IteratorRecordSource(ISSTableScanner scanner)
        {
            this.scanner = scanner;
        }

        public boolean next(List<String> out) throws IOException
        {
            if (partition != null && partition.hasNext())
            {
                Unfiltered unfiltered = partition.next();
                if (unfiltered.isRow())
                {
                    Row row = (Row) unfiltered;
                    out.add(rowRecord(row.clustering(), row.primaryKeyLivenessInfo(), row.deletion().time(), row.deletion().isShadowable()));
                    rowRecords(row, value, out);
                }
                else
                {
                    out.add(markerRecord((RangeTombstoneMarker) unfiltered));
                }
                return true;
            }
            if (partition != null)
            {
                partition.close();
                partition = null;
            }
            if (!scanner.hasNext())
                return false;
            partition = scanner.next();
            out.add(partitionRecord(partition.partitionKey().getKey(), partition.partitionLevelDeletion()));
            Row staticRow = partition.staticRow();
            if (!staticRow.isEmpty())
            {
                out.add(staticRowRecord(staticRow.primaryKeyLivenessInfo(), staticRow.deletion().time()));
                rowRecords(staticRow, value, out);
            }
            return true;
        }

        public void close() throws IOException
        {
            try (ISSTableScanner s = scanner; DataOutputBuffer v = value)
            {
                if (partition != null)
                    partition.close();
            }
        }
    }

    private static void rowRecords(Row row, DataOutputBuffer value, List<String> out) throws IOException
    {
        for (ColumnData cd : row)
        {
            if (cd.column().isComplex())
            {
                ComplexColumnData complex = (ComplexColumnData) cd;
                out.add(complexRecord(cd.column(), complex.complexDeletion(), complex.cellsCount()));
                for (Cell<?> cell : complex)
                    out.add(cellRecord(cell, value));
            }
            else
            {
                out.add(cellRecord((Cell<?>) cd, value));
            }
        }
    }

    /** @param value a buffer for the cell value, cleared before use */
    private static String cellRecord(Cell<?> cell, DataOutputBuffer value) throws IOException
    {
        String path = cell.path() == null ? "-" : Hex.bytesToHex(ByteBufferUtil.getArray(cell.path().get(0)));
        String hex = "";
        if (cell.valueSize() > 0)
        {
            value.clear();
            cell.column().type.writeValue(cell.buffer(), ByteBufferAccessor.instance, value);
            hex = Hex.bytesToHex(value.toByteArray());
        }
        return cellRecord(cell.column(), path, cell.timestamp(), cell.ttl(), cell.localDeletionTime(), hex);
    }

    private static String markerRecord(RangeTombstoneMarker marker)
    {
        if (marker.isBoundary())
        {
            RangeTombstoneBoundaryMarker boundary = (RangeTombstoneBoundaryMarker) marker;
            return markerRecord(marker.clustering().kind(), marker.clustering(), boundary.endDeletionTime(), boundary.startDeletionTime());
        }
        return markerRecord(marker.clustering().kind(), marker.clustering(), ((RangeTombstoneBoundMarker) marker).deletionTime(), null);
    }

    /** The records from a {@link StatefulCursor}, the reader that compaction uses. */
    private static final class CursorRecordSource implements RecordSource
    {
        private final SSTableReader sstable;
        private final StatefulCursor cursor;
        private final DataOutputBuffer value = new DataOutputBuffer();
        private final byte[] transfer = new byte[4096];
        private int state;
        /** True when the partition header has been read and its record not yet given. */
        private boolean atPartitionStart;

        /** @param bounds the segments to read, or null for the whole sstable */
        CursorRecordSource(SSTableReader sstable, Collection<PartitionPositionBounds> bounds, boolean explicitlyEnablePause) throws IOException
        {
            this.sstable = sstable;
            this.cursor = new StatefulCursor(sstable, bounds, DatabaseDescriptor.getCompactionReadDiskAccessMode());
            try
            {
                if (explicitlyEnablePause)
                    cursor.pauseAtEmptyComplexColumns(true);
                state = cursor.readPartitionHeader();
                atPartitionStart = state != DONE;
            }
            catch (Throwable t)
            {
                cursor.close();
                throw t;
            }
        }

        public boolean next(List<String> out) throws IOException
        {
            if (state == DONE)
                return false;
            if (atPartitionStart)
            {
                atPartitionStart = false;
                out.add(partitionRecord(ByteBuffer.wrap(cursor.currPartition().keyBytes(), 0, cursor.currPartition().keyLength()),
                                        cursor.currPartition().deletionTime()));
                return true;
            }
            if (state == PARTITION_END)
            {
                state = cursor.continueReading();
                if (state != DONE)
                {
                    state = cursor.readPartitionHeader();
                    atPartitionStart = state != DONE;
                }
                return state != DONE;
            }
            state = readUnfiltered(out);
            if (state == UNFILTERED_END)
                state = cursor.continueReading();
            return true;
        }

        /** Reads one static row, row or marker, and gives the state after it. */
        private int readUnfiltered(List<String> out) throws IOException
        {
            switch (state)
            {
                case STATIC_ROW_START:
                {
                    cursor.readStaticRowHeader();
                    UnfilteredDescriptor staticRow = cursor.unfiltered();
                    boolean hasHeader = !staticRow.livenessInfo().isEmpty() || !staticRow.deletionTime().isLive();
                    String header = staticRowRecord(staticRow.livenessInfo(), staticRow.deletionTime());
                    List<String> cells = new ArrayList<>();
                    int next = readCells(cursor, cursor.state(), transfer, value, cells);
                    // A writer writes a static row in every partition of a table with
                    // static columns.  The iterator gives an empty one as no static row.
                    if (hasHeader || !cells.isEmpty())
                    {
                        out.add(header);
                        out.addAll(cells);
                    }
                    return next;
                }
                case ROW_START:
                {
                    cursor.readRowHeader();
                    int next = cursor.state();
                    UnfilteredDescriptor row = cursor.unfiltered();
                    // The reader skips an empty row inside readRowHeader.  When the skip
                    // ends the row loop, the descriptor still holds the empty row.
                    if (next != CELL_HEADER_START && row.livenessInfo().isEmpty() && row.deletionTime().isLive())
                        return next;
                    DeletionTime deletion = rowDeletion(row);
                    out.add(rowRecord(row.toClusteringPrefix(sstable.header.clusteringTypes()), row.livenessInfo(), deletion,
                                      row.isShadowableDeletion() && !deletion.isLive()));
                    return readCells(cursor, next, transfer, value, out);
                }
                case TOMBSTONE_START:
                {
                    cursor.readTombstoneMarker();
                    UnfilteredDescriptor marker = cursor.unfiltered();
                    out.add(markerRecord(marker.clusteringKind(),
                                         marker.toClusteringPrefix(sstable.header.clusteringTypes()),
                                         marker.deletionTime(),
                                         marker.isBoundary() ? marker.deletionTime2() : null));
                    return cursor.state();
                }
                default:
                    throw new IllegalStateException("state " + state);
            }
        }

        public void close() throws IOException
        {
            try (StatefulCursor c = cursor; DataOutputBuffer v = value)
            {
            }
        }
    }

    /** The row deletion as the iterator gives it: a shadowable deletion under newer row liveness is LIVE. */
    private static DeletionTime rowDeletion(UnfilteredDescriptor row)
    {
        if (row.isShadowableDeletion() && row.livenessInfo().timestamp() > row.deletionTime().markedForDeleteAt())
            return DeletionTime.LIVE;
        return row.deletionTime();
    }

    private static int readCells(StatefulCursor cursor, int state, byte[] transfer, DataOutputBuffer value, List<String> out) throws IOException
    {
        SSTableCursorReader.CellCursor cc = cursor.cellCursor();
        // The cursor gives cells, not column headers.  The CPLX record therefore comes from the
        // first cell of a column, or from the position of a column that has no cells.
        ColumnMetadata lastComplex = null;
        // The CPLX record of the current complex column, and the count of cells the cursor gave for it.
        // The count on disk can include cells that the dropped-column filter removes, so the record is
        // completed with the cells actually given, as the iterator counts them.
        int complexRecordIndex = -1;
        int complexCells = 0;
        try
        {
            while (true)
            {
                if (state == CELL_END)
                {
                    state = cursor.continueReading();
                    continue;
                }
                // A row with no cells ends at the next unfiltered or at the partition end.
                if (state != CELL_HEADER_START)
                    return state;

                state = cursor.readCellHeader();
                // Any state other than CELL_VALUE_START or CELL_END gives no cell: the dropped-column
                // filter removed the rest of the row.  producedCell can still be true then, from the
                // dropped cell.  StatefulCursor uses the same test.
                if (state != CELL_VALUE_START && state != CELL_END)
                    return state;
                // CELL_END without a cell is the position of a column that has no cells.
                boolean atPosition = cc.producedCell || state == CELL_END;
                if (atPosition && cc.cellColumn.isComplex() && cc.cellColumn != lastComplex)
                {
                    completeComplexRecord(out, complexRecordIndex, complexCells);
                    lastComplex = cc.cellColumn;
                    complexRecordIndex = -1;
                    complexCells = 0;
                    // With no complex deletion on disk, the iterator has the column only if it keeps a cell.
                    if (cc.complexDeletionPresent)
                    {
                        complexRecordIndex = out.size();
                        out.add(complexRecord(cc.cellColumn, cc.complexDeletion, 0));
                    }
                }
                else if (atPosition && !cc.cellColumn.isComplex())
                {
                    completeComplexRecord(out, complexRecordIndex, complexCells);
                    complexRecordIndex = -1;
                    lastComplex = null;
                }
                if (!cc.producedCell)
                    continue; // a complex column that holds a deletion and no cells
                if (droppedByRowBuilder(cursor.unfiltered().deletionTime(), cc))
                {
                    if (state == CELL_VALUE_START)
                        state = cursor.skipCellValue();
                    continue;
                }
                if (cc.cellColumn.isComplex())
                {
                    if (complexRecordIndex < 0)
                    {
                        complexRecordIndex = out.size();
                        out.add(complexRecord(cc.cellColumn, cc.complexDeletion, 0));
                    }
                    complexCells++;
                }

                String path = cc.cellPathLength < 0 ? "-" : Hex.bytesToHex(Arrays.copyOf(cc.cellPathBuffer, cc.cellPathLength));
                String hex = "";
                if (state == CELL_VALUE_START)
                {
                    value.clear();
                    state = cursor.copyCellValue(value, transfer);
                    hex = Hex.bytesToHex(value.toByteArray());
                }
                out.add(cellRecord(cc.cellColumn, path, cc.cellLiveness.timestamp(), cc.cellLiveness.ttl(),
                                   cc.cellLiveness.localDeletionTime(), hex));
            }
        }
        finally
        {
            completeComplexRecord(out, complexRecordIndex, complexCells);
        }
    }

    /**
     * True if the iterator read does not keep the cell.  BTreeRow.Builder.addCell drops a cell at or below
     * the row deletion, and BTreeRow.CellResolver drops a collection element below the complex deletion.
     */
    private static boolean droppedByRowBuilder(DeletionTime rowDeletion, SSTableCursorReader.CellCursor cc)
    {
        long timestamp = cc.cellLiveness.timestamp();
        if (!rowDeletion.isLive() && rowDeletion.deletes(timestamp))
            return true;
        return cc.cellColumn.isComplex() && !cc.complexDeletion.isLive() && timestamp < cc.complexDeletion.markedForDeleteAt();
    }

    /** Replaces the {@code n=0} of the CPLX record at {@code index} with the count of cells the cursor gave. */
    private static void completeComplexRecord(List<String> out, int index, int cells)
    {
        if (index < 0)
            return;
        String record = out.get(index);
        out.set(index, record.substring(0, record.lastIndexOf(" n=")) + " n=" + cells);
    }

    public static String partitionRecord(ByteBuffer key, DeletionTime deletion)
    {
        return "P key=" + ByteBufferUtil.bytesToHex(key) + " del=" + deletion(deletion);
    }

    public static String rowRecord(ClusteringPrefix<?> clustering, LivenessInfo liveness, DeletionTime deletion, boolean shadowable)
    {
        return "R ck=" + clustering(clustering) +
               " live=" + liveness.timestamp() + ',' + liveness.ttl() + ',' + liveness.localExpirationTime() +
               " del=" + deletion(deletion) + (shadowable ? " shadowable" : "");
    }

    public static String staticRowRecord(LivenessInfo liveness, DeletionTime deletion)
    {
        return "SR live=" + liveness.timestamp() + ',' + liveness.ttl() + ',' + liveness.localExpirationTime() +
               " del=" + deletion(deletion);
    }

    public static String markerRecord(ClusteringPrefix.Kind kind, ClusteringPrefix<?> clustering, DeletionTime deletion, DeletionTime open)
    {
        return "TM " + kind + " ck=" + clustering(clustering) + " del=" + deletion(deletion) +
               (open == null ? "" : " open=" + deletion(open));
    }

    public static String complexRecord(ColumnMetadata column, DeletionTime deletion, int cells)
    {
        return "CPLX " + column.name + " del=" + deletion(deletion) + " n=" + cells;
    }

    public static String cellRecord(ColumnMetadata column, String path, long timestamp, int ttl, long localDeletionTime, String value)
    {
        return "CELL " + column.name + " path=" + path + " live=" + timestamp + ',' + ttl + ',' + localDeletionTime + " v=" + value;
    }

    private static String deletion(DeletionTime deletion)
    {
        return deletion.markedForDeleteAt() + "," + deletion.localDeletionTime();
    }

    private static String clustering(ClusteringPrefix<?> clustering)
    {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < clustering.size(); i++)
        {
            ByteBuffer value = clustering.bufferAt(i);
            sb.append(i == 0 ? "" : ":").append(value == null ? "null" : ByteBufferUtil.bytesToHex(value));
        }
        return sb.toString();
    }
}
