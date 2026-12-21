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

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.cassandra.db.BufferClustering;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.RangeTombstone;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.CellPath;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.btree.BTree;

/**
 * Writes rows straight to an sstable, with no memtable and no CQL.  This writes values that CQL cannot:
 * a complex deletion at {@code Long.MIN_VALUE}, which {@link Row.Builder} drops, and local deletion times
 * that do not come from the server clock, on partition deletions, range tombstones, rows, complex columns
 * and cells.
 * <p>
 * The tables have {@code int} partition and clustering keys, and {@code map<int, int>} collections.
 */
final class DirectSSTableWriter
{
    private final ColumnFamilyStore cfs;
    private final TableMetadata metadata;
    private final List<PartitionUpdate> updates = new ArrayList<>();
    /** See {@link #keepShadowedData()}. */
    private boolean keepShadowedData;

    DirectSSTableWriter(ColumnFamilyStore cfs)
    {
        this.cfs = cfs;
        this.metadata = cfs.metadata();
    }

    /**
     * Writes the partitions as they are given.  By default the writer drops what the partition deletion
     * covers, as a memtable flush does: a range tombstone that does not supersede it, and the cells and
     * liveness of a row that it covers.  An sstable written by an older version, or streamed in, can still
     * hold them.
     */
    DirectSSTableWriter keepShadowedData()
    {
        keepShadowedData = true;
        return this;
    }

    /** Adds one partition that holds {@code rows}.  A static row goes in as the static row. */
    DirectSSTableWriter partition(int pk, Row... rows)
    {
        return partition(pk, DeletionTime.LIVE, new RangeTombstone[0], rows);
    }

    /**
     * Adds one partition with a partition deletion, range tombstones and rows.  The writer turns
     * overlapping range tombstones into bound and boundary markers.
     */
    DirectSSTableWriter partition(int pk, DeletionTime partitionDeletion, RangeTombstone[] rangeTombstones, Row... rows)
    {
        PartitionUpdate.Builder builder = new PartitionUpdate.Builder(metadata, metadata.partitioner.decorateKey(ByteBufferUtil.bytes(pk)),
                                                                      metadata.regularAndStaticColumns(), rows.length, !keepShadowedData);
        if (!partitionDeletion.isLive())
            builder.addPartitionDeletion(partitionDeletion);
        for (RangeTombstone rangeTombstone : rangeTombstones)
            builder.add(rangeTombstone);
        for (Row row : rows)
            builder.add(row);
        updates.add(builder.build());
        return this;
    }

    /** Writes the partitions to one new sstable and adds it to the live set. */
    void write()
    {
        assert !updates.isEmpty() : "no partitions to write";
        updates.sort((a, b) -> a.partitionKey().compareTo(b.partitionKey()));
        EncodingStats stats = EncodingStats.merge(updates, PartitionUpdate::stats);
        SerializationHeader header = new SerializationHeader(true, metadata, metadata.regularAndStaticColumns(), stats);
        Descriptor descriptor = cfs.newSSTableDescriptor(cfs.getDirectories().getDirectoryForNewSSTables());
        try (SSTableTxnWriter writer = SSTableTxnWriter.create(cfs, descriptor, updates.size(), ActiveRepairService.UNREPAIRED_SSTABLE,
                                                               null, false, header))
        {
            for (PartitionUpdate update : updates)
                writer.append(update.unfilteredIterator());
            cfs.addSSTables(writer.finish(true));
        }
        updates.clear();
    }

    /** A row with the given primary key liveness (or none), row deletion, and column data. */
    static Row row(int ck, LivenessInfo liveness, DeletionTime rowDeletion, ColumnData... data)
    {
        return BTreeRow.create(clustering(ck), liveness, new Row.Deletion(rowDeletion, false), build(data));
    }

    static Row staticRow(DeletionTime rowDeletion, ColumnData... data)
    {
        return BTreeRow.create(Clustering.STATIC_CLUSTERING, LivenessInfo.EMPTY, new Row.Deletion(rowDeletion, false), build(data));
    }

    /** A range tombstone over the clusterings {@code start} to {@code end}, both included. */
    static RangeTombstone rangeTombstone(int start, int end, DeletionTime deletion)
    {
        return new RangeTombstone(Slice.make(clustering(start), clustering(end)), deletion);
    }

    /** Builds the column data directly, as {@link Row.Builder} drops a complex deletion at {@code Long.MIN_VALUE}. */
    static ColumnData complex(ColumnMetadata column, DeletionTime complexDeletion, Cell<?>... cells)
    {
        BTree.Builder<Cell<?>> builder = BTree.builder(column.cellComparator());
        for (Cell<?> cell : cells)
            builder.add(cell);
        return ComplexColumnData.unsafeConstruct(column, builder.build(), complexDeletion);
    }

    static Cell<?> live(ColumnMetadata column, long timestamp, int value)
    {
        return BufferCell.live(column, timestamp, ByteBufferUtil.bytes(value));
    }

    static Cell<?> liveElement(ColumnMetadata column, long timestamp, int key, int value)
    {
        return BufferCell.live(column, timestamp, ByteBufferUtil.bytes(value), CellPath.create(ByteBufferUtil.bytes(key)));
    }

    static Cell<?> tombstone(ColumnMetadata column, long timestamp, long localDeletionTime)
    {
        return BufferCell.tombstone(column, timestamp, localDeletionTime);
    }

    static Cell<?> elementTombstone(ColumnMetadata column, long timestamp, long localDeletionTime, int key)
    {
        return BufferCell.tombstone(column, timestamp, localDeletionTime, CellPath.create(ByteBufferUtil.bytes(key)));
    }

    /** A cell with a ttl and the given local deletion time, which can be invalid. */
    static Cell<?> expiring(ColumnMetadata column, long timestamp, int ttl, long localDeletionTime, int value)
    {
        return new BufferCell(column, timestamp, ttl, localDeletionTime, ByteBufferUtil.bytes(value), null);
    }

    /** As {@link #expiring}, for a collection element. */
    static Cell<?> expiringElement(ColumnMetadata column, long timestamp, int ttl, long localDeletionTime, int key, int value)
    {
        CellPath path = CellPath.create(ByteBufferUtil.bytes(key));
        return new BufferCell(column, timestamp, ttl, localDeletionTime, ByteBufferUtil.bytes(value), path);
    }

    private static Clustering<ByteBuffer> clustering(int ck)
    {
        return new BufferClustering(ByteBufferUtil.bytes(ck));
    }

    private static Object[] build(ColumnData... data)
    {
        ColumnData[] sorted = data.clone();
        Arrays.sort(sorted, ColumnData.comparator);
        return BTree.build(Arrays.asList(sorted));
    }
}
