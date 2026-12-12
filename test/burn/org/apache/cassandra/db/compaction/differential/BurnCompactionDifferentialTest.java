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

import java.io.FileOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config.CorruptedTombstoneStrategy;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.junit.Assert.assertTrue;

/**
 * Burn counterpart to {@link ParameterizedCompactionDifferentialTest}. It runs the same
 * {@link DifferentialSchemas#minimalCorpus() corpus} under BIG and BTI at a large scale. It fails unless at least
 * {@link #MIN_TOTAL_ROWS} rows go through the cursor-vs-iterator differential. It is a separate class so the
 * matrix stays fast.
 *
 * <p>These system properties drive it:
 * <ul>
 *   <li>{@link CassandraRelevantProperties#TEST_COMPACTION_BURN_SCALE} sizes each shape (default
 *       {@link #DEFAULT_SCALE}).</li>
 *   <li>{@link CassandraRelevantProperties#TEST_COMPACTION_BURN_MINUTES} is a wall-clock budget in minutes for each format
 *       (default 0).</li>
 *   <li>{@link CassandraRelevantProperties#TEST_COMPACTION_BURN_TARGET_ROWS} is a row target (default 0).</li>
 *   <li>{@link CassandraRelevantProperties#TEST_COMPACTION_BURN_CHECKPOINT} is the path of the progress file
 *       (default {@code build/test/logs/burn-checkpoint.tsv}).</li>
 * </ul>
 * The corpus repeats in rounds until the time budget elapses and the row target is reached. With both at 0,
 * the corpus runs once.
 *
 * <p>Each shape's table is dropped once its check passes, so the heap holds one shape at a time. Each passed
 * shape appends one fsync'd line to the progress file, so the file survives a JVM crash.
 *
 * <p>On an ant line, pass these properties inside {@code -Dtest.jvm.args="..."}. A bare {@code -D} does not
 * reach the forked test JVM.
 */
@RunWith(Parameterized.class)
public class BurnCompactionDifferentialTest extends DifferentialCompactionTester
{
    @Parameterized.Parameter
    public String format;

    @Parameterized.Parameters(name = "format={0}")
    public static Collection<Object[]> formats()
    {
        return List.of(new Object[]{ "big" }, new Object[]{ "bti" });
    }

    /** Default scale, chosen so the corpus yields at least {@link #MIN_TOTAL_ROWS} rows. */
    static final int DEFAULT_SCALE = 80;

    /** The fewest rows a run may compact and still pass. */
    static final long MIN_TOTAL_ROWS = 100_000;

    @Override
    protected boolean scaleCapture()
    {
        return true;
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

    @Test
    public void burnCorpus() throws Exception
    {
        int scale = CassandraRelevantProperties.TEST_COMPACTION_BURN_SCALE.getInt(DEFAULT_SCALE);
        assertTrue("burn scale must be positive", scale > 0);
        int budgetMinutes = CassandraRelevantProperties.TEST_COMPACTION_BURN_MINUTES.getInt();
        assertTrue("burn minutes must not be negative", budgetMinutes >= 0);
        long targetRows = CassandraRelevantProperties.TEST_COMPACTION_BURN_TARGET_ROWS.getLong();
        assertTrue("burn target rows must not be negative", targetRows >= 0);

        List<DifferentialSchema> corpus = DifferentialSchemas.minimalCorpus();
        Path checkpointPath = Paths.get(CassandraRelevantProperties.TEST_COMPACTION_BURN_CHECKPOINT.getString());

        long startNanos = System.nanoTime();
        long deadlineNanos = budgetMinutes > 0 ? startNanos + TimeUnit.MINUTES.toNanos(budgetMinutes) : 0;

        long totalRows = 0;
        long totalBytes = 0;
        long totalUncompressed = 0;
        int round = 0;
        try (BurnCheckpoint checkpoint = BurnCheckpoint.open(checkpointPath))
        {
            checkpoint.record(String.format("# burn start format=%s scale=%d minutes=%d target_rows=%d shapes=%d",
                                            format, scale, budgetMinutes, targetRows, corpus.size()));
            logger.info("burn run on {} starting at scale {} for {} minute(s), target {} rows, across {} corpus shapes; checkpoint at {}",
                        format, scale, budgetMinutes, targetRows, corpus.size(), checkpointPath.toAbsolutePath());

            do
            {
                round++;
                int shapeNum = 0;
                for (DifferentialSchema schema : corpus)
                {
                    shapeNum++;
                    // alternate the shapes between the test/conf strategy and disabled, the production default
                    CorruptedTombstoneStrategy strategy = (shapeNum + round) % 2 == 0 ? CorruptedTombstoneStrategy.exception
                                                                                       : CorruptedTombstoneStrategy.disabled;
                    ShapeStats shape = runShape(schema, scale, round, strategy);
                    totalRows += shape.rows;
                    totalBytes += shape.bytes;
                    totalUncompressed += shape.uncompressedBytes;
                    long elapsedSec = (System.nanoTime() - startNanos) / 1_000_000_000L;

                    // record the pass before the next shape starts, so a crash keeps it
                    checkpoint.record(String.format("format=%s\tround=%d\tshape=%d/%d\t%s\tcorrupted_tombstone_strategy=%s\trows=%d\tbytes=%d\tuncompressed=%d\t" +
                                                    "cumulative_rows=%d\tcumulative_bytes=%d\tcumulative_uncompressed=%d\telapsed_s=%d\tPASS",
                                                    format, round, shapeNum, corpus.size(), schema.name(), strategy,
                                                    shape.rows, shape.bytes, shape.uncompressedBytes,
                                                    totalRows, totalBytes, totalUncompressed, elapsedSec));
                    logger.info("burn progress on {}: round {} shape {}/{} {} compacted {} rows / {} bytes on disk / {} uncompressed " +
                                "(cumulative {} rows, {} bytes, {} uncompressed, {}s elapsed)",
                                format, round, shapeNum, corpus.size(), schema.name(),
                                shape.rows, shape.bytes, shape.uncompressedBytes,
                                totalRows, totalBytes, totalUncompressed, elapsedSec);
                }
                // run another round while the time budget has not elapsed or the row target has not been reached
                boolean underTimeBudget = deadlineNanos != 0 && System.nanoTime() < deadlineNanos;
                boolean underRowTarget = targetRows > 0 && totalRows < targetRows;
                if (!underTimeBudget && !underRowTarget)
                    break;
            }
            while (true);

            checkpoint.record(String.format("# burn done format=%s rounds=%d cumulative_rows=%d cumulative_bytes=%d cumulative_uncompressed=%d",
                                            format, round, totalRows, totalBytes, totalUncompressed));
        }

        logger.info("burn run on {} at scale {} processed {} rows / {} bytes on disk / {} uncompressed across {} round(s) of the corpus",
                    format, scale, totalRows, totalBytes, totalUncompressed, round);
        assertTrue("burn run on " + format + " processed only " + totalRows + " rows at scale " + scale + "; expected at least " +
                   MIN_TOTAL_ROWS + " (raise -D" + CassandraRelevantProperties.TEST_COMPACTION_BURN_SCALE.getKey() + ")",
                   totalRows >= MIN_TOTAL_ROWS);
    }

    /**
     * Writes one shape, asserts the cursor and iterator paths agree, then drops its table so its data does
     * not stay resident into the next shape. Returns the rows and bytes compacted for this shape. The
     * structural guards run only on the first round, because every round regenerates identical data.
     */
    private ShapeStats runShape(DifferentialSchema schema, int scale, int round, CorruptedTombstoneStrategy strategy) throws Exception
    {
        CorruptedTombstoneStrategy originalStrategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
        try
        {
            ColumnFamilyStore cfs = writeAndGuardShape(schema, scale, round == 1);
            ShapeStats stats = ShapeStats.measure(cfs);
            assertCursorMatchesIteratorForShape(cfs, schema);
            // "DROP TABLE %s" targets currentTable(), which is still this shape: neither call above creates a table.
            dropTable("DROP TABLE %s");
            return stats;
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(originalStrategy);
        }
    }

    /** The rows and bytes one shape put on disk before compaction: what the differential run validated. */
    private static final class ShapeStats
    {
        final long rows;
        final long bytes;             // compressed bytes on disk
        final long uncompressedBytes; // logical payload before compression

        private ShapeStats(long rows, long bytes, long uncompressedBytes)
        {
            this.rows = rows;
            this.bytes = bytes;
            this.uncompressedBytes = uncompressedBytes;
        }

        /** Sums the three totals across the live set in one pass. */
        static ShapeStats measure(ColumnFamilyStore cfs)
        {
            long rows = 0;
            long bytes = 0;
            long uncompressed = 0;
            for (SSTableReader sstable : cfs.getLiveSSTables())
            {
                rows += sstable.getTotalRows();
                bytes += sstable.onDiskLength();
                uncompressed += sstable.uncompressedLength();
            }
            return new ShapeStats(rows, bytes, uncompressed);
        }
    }

    /**
     * An append-only progress file. It flushes and fsyncs each line, so a JVM crash or kill keeps every line
     * already written. A line that starts with {@code #} marks the start or end of a run. Each other line
     * records one passed shape and the running totals.
     */
    private static final class BurnCheckpoint implements AutoCloseable
    {
        private final FileOutputStream out;

        private BurnCheckpoint(FileOutputStream out)
        {
            this.out = out;
        }

        static BurnCheckpoint open(Path path) throws IOException
        {
            Path parent = path.toAbsolutePath().getParent();
            if (parent != null)
                Files.createDirectories(parent);
            // append, so a restart keeps the lines of earlier runs
            return new BurnCheckpoint(new FileOutputStream(path.toFile(), true));
        }

        void record(String line) throws IOException
        {
            out.write((line + '\n').getBytes(StandardCharsets.UTF_8));
            out.flush();          // push out of the JVM buffer, so the line survives a kill of this process
            out.getFD().sync();   // force to disk, so it also survives an OS crash or power loss
        }

        @Override
        public void close() throws IOException
        {
            out.close();
        }
    }
}
