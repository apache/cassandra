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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableList;

import org.junit.After;
import org.junit.AssumptionViolatedException;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.quicktheories.core.Gen;
import org.quicktheories.generators.SourceDSL;
import org.quicktheories.impl.JavaRandom;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config.CorruptedTombstoneStrategy;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.compaction.CursorCompactor;
import org.apache.cassandra.db.compaction.CursorReadRecords;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.SetType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.KeyIterator;
import org.apache.cassandra.io.sstable.SSTableIdFactory;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.AbstractTypeGenerators;
import org.apache.cassandra.utils.AbstractTypeGenerators.TypeGenBuilder;
import org.apache.cassandra.utils.AbstractTypeGenerators.ValueDomain;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CassandraGenerators;
import org.apache.cassandra.utils.CassandraGenerators.TableMetadataBuilder;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Generators;

import static org.apache.cassandra.utils.Generators.IDENTIFIER_GEN;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Randomized soak for the cursor-vs-iterator differential harness: random supported schemas and
 * multi-round workloads flushed into overlapping sstables, then byte+logical comparison of both paths.
 *
 * Every failure message carries its seed. To replay a failure, pass
 * -Dcassandra.test.differential.seed=N inside -Dtest.jvm.args, because plain ant does not pass the
 * property to the forked test JVM. The failing seed becomes example 0. You can also pass the seed to
 * {@code withFixedSeed} below.
 */
@RunWith(Parameterized.class)
public class RandomDifferentialCompactionTest extends DifferentialCompactionTester
{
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

    static
    {
        // make generated blobs deterministic per seed
        CassandraRelevantProperties.TEST_BLOB_SHARED_SEED.setInt(42);
    }

    private static final int DEFAULT_EXAMPLES = 10;
    private static final int EXAMPLES = CassandraRelevantProperties.TEST_DIFFERENTIAL_EXAMPLES.getInt(DEFAULT_EXAMPLES);

    /** Long enough that expiry can never fall between the two differential runs. */
    private static final int SOAK_TTL_SECONDS = 30 * 24 * 60 * 60;

    /**
     * Base of the small explicit-timestamp pool: 2100-01-01T00:00:00Z in microseconds. It is fixed, so a
     * replayed seed writes the same pool timestamps on any day, and it sits above the wall clock so the
     * pooled writes always beat the server-generated timestamps.
     */
    private static final long TIE_POOL_BASE = 4102444800000000L;

    /** Width of the pool the random workload draws from. */
    private static final int TIE_POOL_WIDTH = 3;

    /** Upper bound of the per-example draw for rows written into a wide partition per round; the floor is a quarter of it. */
    private static final int WIDE_PARTITION_ROWS_PER_ROUND_MAX =
        CassandraRelevantProperties.TEST_DIFFERENTIAL_WIDE_PARTITION_ROWS_PER_ROUND.getInt();
    private static final int WIDE_PARTITION_ROWS_PER_ROUND_MIN =
        Math.min(WIDE_PARTITION_ROWS_PER_ROUND_MAX, Math.max(2, WIDE_PARTITION_ROWS_PER_ROUND_MAX / 4));

    /** column_index_size values in KiB, one drawn per example, weighted low. */
    private static final int[] COLUMN_INDEX_SIZES_KIB = { 1, 1, 1, 2, 2, 4, 8, 16 };

    /** Redraws allowed before a wide clustering that will not fit the key limit is treated as a failure. */
    private static final int CLUSTERING_REDRAWS = 32;

    /** The corrupted_tombstone_strategy values an example runs under. */
    private static final CorruptedTombstoneStrategy[] STRATEGIES = { CorruptedTombstoneStrategy.exception, CorruptedTombstoneStrategy.disabled };
    /** The strategies the run used; asserted at the end of {@link #randomizedDifferential}. */
    private final Set<CorruptedTombstoneStrategy> strategies = EnumSet.noneOf(CorruptedTombstoneStrategy.class);

    /** Run-level index-block coverage; asserted at the end of {@link #randomizedDifferential}. */
    private int examplesWithRowIndex;
    private int rowIndexPartitions;
    private final Set<DifferentialTimestamps.Range> timestampRanges = new HashSet<>();
    /** The schema changes of the run, by kind; asserted at the end of {@link #randomizedDifferential}. */
    private final Set<String> schemaChanges = new HashSet<>();
    /** The kinds of schema change the run must make; each must be in {@link #schemaChanges}. */
    private final Set<String> requiredSchemaChanges = new HashSet<>();
    /** Input sstables that the cursor read of a token range compared with the iterator; asserted at the end of {@link #randomizedDifferential}. */
    private int boundedReads;
    /** Run-level counts of the collection and UDT data on disk in the input sstables; asserted at the end of {@link #randomizedDifferential}. */
    private final CollectionDataCounts collectionData = new CollectionDataCounts();

    @Test
    public void randomizedDifferential() throws Throwable
    {
        // a zero or negative example count would pass having compared nothing
        assertTrue("cassandra.test.differential.examples must be > 0, got " + EXAMPLES, EXAMPLES > 0);
        long nowMicros = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        assertTrue("the explicit-timestamp pool must sit above the wall clock: TIE_POOL_BASE=" +
                   TIE_POOL_BASE + " nowMicros=" + nowMicros, TIE_POOL_BASE > nowMicros);
        SeedRunner runner = new SeedRunner(EXAMPLES);
        runner.run(this::runOneExample);
        if (EXAMPLES >= STRATEGIES.length)
            assertEquals("a run must use every corrupted_tombstone_strategy", EnumSet.copyOf(Arrays.asList(STRATEGIES)), strategies);
        assertEquals("a run must draw every timestamp range; drew " + timestampRanges + " over " + EXAMPLES + " examples (run seed " +
                     runner.startSeed + ')', EnumSet.allOf(DifferentialTimestamps.Range.class), timestampRanges);

        // assert the soak actually built a row index somewhere, so it does not silently cover nothing
        logger.info("{} of {} examples produced a partition with a row index; {} indexed " +
                    "partitions in total", examplesWithRowIndex, EXAMPLES, rowIndexPartitions);
        assertTrue("no example produced a partition with a row index over " + EXAMPLES + " examples (run seed " +
                   runner.startSeed + "): every partition stayed below column_index_size, so the writer built " +
                   "no row index and none was read back",
                   examplesWithRowIndex > 0);
        logger.info("timestamp ranges drawn in this run: {}", timestampRanges);
        logger.info("collection and UDT data in the input sstables of this run: {}", collectionData);
        collectionData.assertEachSeen(EXAMPLES, runner.startSeed);
        assertTrue("no cursor read of a token range compared an input sstable over " + EXAMPLES + " examples (run seed " +
                   runner.startSeed + ')', boundedReads > 0);
        logger.info("schema changes in this run: {}", schemaChanges);
        // the first examples of a run force these: each holds a static column with no UDT, which SchemaChange.addable
        // keeps, so dropAndAdd drops a static in examples 0, 2 and 4, and half drop with data in the memtable
        requiredSchemaChanges.add("a static column dropped");
        requiredSchemaChanges.add("a column dropped while the memtable holds data");
        requiredSchemaChanges.add("a drop above the oldest write in the sstables");
        for (String kind : requiredSchemaChanges)
            assertTrue("no example made the schema change '" + kind + "' over " + EXAMPLES + " examples (run seed " +
                       runner.startSeed + ')', schemaChanges.contains(kind));
    }

    /** Generates a row whose clustering fits the 64KiB key limit, redrawing until it does. */
    private static ByteBuffer[] generateRowWithLegalClustering(Gen<ByteBuffer[]> dataGen,
                                                               JavaRandom qtRandom,
                                                               int partitionColumnCount,
                                                               int primaryColumnCount)
    {
        for (int attempt = 0; attempt < CLUSTERING_REDRAWS; attempt++)
        {
            ByteBuffer[] row = dataGen.generate(qtRandom);
            int sum = 0;
            for (int i = partitionColumnCount; i < primaryColumnCount; i++)
                sum += row[i] == null ? 0 : row[i].remaining();
            // one sum check covers both of validate's rejections
            if (sum <= FBUtilities.MAX_UNSIGNED_SHORT)
                return row;
        }
        throw new AssertionError("no generated row in " + CLUSTERING_REDRAWS + " draws had a clustering " +
                                 "under " + FBUtilities.MAX_UNSIGNED_SHORT + " bytes");
    }

    private void runOneExample(long seed, int exampleIndex) throws Throwable
    {
        JavaRandom qtRandom = new JavaRandom(seed);
        Random workload = new Random(seed);

        TableMetadata metadata = generateSupportedMetadata(seed, qtRandom, workload, exampleIndex < DifferentialTimestamps.Range.values().length);

        maybeCreateUDTs(metadata);
        String createTableCql = metadata.toCqlString(true, false, false)
                                        .replaceAll("org.apache.cassandra.db.marshal.", "");
        logger.info("randomizedDifferential seed={} TIE_POOL_BASE={} schema:\n{}", seed, TIE_POOL_BASE, createTableCql);
        createTable(KEYSPACE, createTableCql);
        // the CQL embeds the generator's table name; createTable's returned name is not it
        ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, metadata.name);
        cfs.disableAutoCompaction();

        // the first examples of a run take each range in turn, so every run covers every range
        DifferentialTimestamps.Range[] ranges = DifferentialTimestamps.Range.values();
        DifferentialTimestamps timestamps = exampleIndex < ranges.length ? DifferentialTimestamps.of(ranges[exampleIndex], seed)
                                                                         : DifferentialTimestamps.forSeed(seed);
        logger.info("seed={} timestamps={}", seed, timestamps.range());
        timestampRanges.add(timestamps.range());
        Example example = new Example(metadata, qtRandom, workload, timestamps, allowsEmptyValues(seed));
        SchemaChange schemaChange = new SchemaChange(example, seed, exampleIndex);
        // A wide clustering makes a BIG row index entry larger than the test config's 8MiB read limit.  The
        // reads during the writes and the SELECT of assertDesignatedTieResolved need the raise, so it comes first.
        DataStorageSpec.LongBytesBound originalRowIndexReadFail = DatabaseDescriptor.getRowIndexReadSizeFailThreshold();
        CorruptedTombstoneStrategy originalStrategy = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        int originalColumnIndexSizeKiB = DatabaseDescriptor.getColumnIndexSizeInKiB();
        DatabaseDescriptor.setRowIndexReadSizeFailThreshold(new DataStorageSpec.LongBytesBound("1GiB"));
        try
        {
            example.writeRounds(schemaChange);
            schemaChange.dropAfterLastRound();

            // test/conf sets corrupted_tombstone_strategy to exception, but production runs with disabled, which
            // turns the checks off on both paths.  The first two examples take one each, and the rest draw it.
            CorruptedTombstoneStrategy strategy = exampleIndex < 2 ? STRATEGIES[exampleIndex]
                                                                   : STRATEGIES[new Random(seed ^ 0x5EEDL).nextInt(STRATEGIES.length)];
            logger.info("seed={} corrupted_tombstone_strategy={}", seed, strategy);
            strategies.add(strategy);
            DatabaseDescriptor.setCorruptedTombstoneStrategy(strategy);
            // set column_index_size for the compaction only, so the row index under test is the one compaction built
            DatabaseDescriptor.setColumnIndexSizeInKiB(example.columnIndexSizeKiB);

            // its own random source, so this check does not change the later draws of a replayed seed.  The
            // sstables are sorted by their keys and size, because their ids, and so the set order, change between runs.
            Random rangeDraws = new Random(seed ^ 0xB0B0L);
            List<SSTableReader> inputs = new ArrayList<>(cfs.getLiveSSTables());
            inputs.sort(Comparator.comparing(SSTableReader::getFirst).thenComparing(SSTableReader::getLast).thenComparingLong(SSTableReader::onDiskLength));
            for (SSTableReader input : inputs)
            {
                collectionData.add(input);
                if (assertBoundedCursorReadMatchesIterator(input, rangeDraws))
                    boundedReads++;
            }
            assertCursorMatchesIterator(cfs);
            assertCursorMatchesIteratorWithPurging(cfs);
            assertCursorMatchesIteratorOnSubset(cfs, workload);

            // one flush per round leaves the tie candidates in different sstables, so the tie-break is reached
            int inputSSTables = cfs.getLiveSSTables().size();
            assertTrue("one flush per round must leave one input sstable per round, got " + inputSSTables +
                       " for " + example.rounds + " rounds", inputSSTables >= example.rounds);
            // commit one real cursor compaction so the tied row can be read back out of what compaction wrote
            commitCompaction(cfs, cfs.getLiveSSTables(), true, cfs.getDefaultGcBefore(FBUtilities.nowInSeconds()));

            // count indexed partitions over the committed output, to confirm the soak built a row index
            int indexedThisExample = 0;
            for (SSTableReader output : cfs.getLiveSSTables())
            {
                // the cursor reader must also read what compaction wrote: a row index and merged EncodingStats
                CursorReadRecords.assertCursorReadMatchesIterator(output);
                indexedThisExample += assertEveryRowReadableThroughASlice(output);
            }
            rowIndexPartitions += indexedThisExample;
            if (indexedThisExample > 0)
                examplesWithRowIndex++;
            logger.info("seed={} column_index_size={}KiB clustering={} widePartitions={} widePartitionRows/round={} -> {} indexed partitions",
                        seed, example.columnIndexSizeKiB, example.clusteringColumnCount, example.widePartitionCount,
                        example.widePartitionRowsPerRound, indexedThisExample);

            example.assertDesignatedTieResolved();
        }
        finally
        {
            DatabaseDescriptor.setColumnIndexSizeInKiB(originalColumnIndexSizeKiB);
            DatabaseDescriptor.setRowIndexReadSizeFailThreshold(originalRowIndexReadFail);
            DatabaseDescriptor.setCorruptedTombstoneStrategy(originalStrategy);
        }
    }

    /**
     * Compares the two paths with purging: a fixed {@code nowInSec} after gc grace, and {@code gcBefore}
     * after the latest local deletion time, so every expired cell and tombstone can be purged.
     */
    private void assertCursorMatchesIteratorWithPurging(ColumnFamilyStore cfs) throws Exception
    {
        long now = FBUtilities.nowInSeconds() + cfs.metadata().params.gcGraceSeconds + SOAK_TTL_SECONDS + 1;
        long latest = latestLocalDeletionTime(cfs.getLiveSSTables());
        long gcBefore = latest == Long.MIN_VALUE ? now : Math.max(now, latest + 1);
        assertCursorMatchesIterator(cfs, cfs.getLiveSSTables(), taskWithFixedNow(Math.max(now, gcBefore)), gcBefore);
    }

    /**
     * Compaction of a token subrange gives the cursor the position bounds of the range, not the whole
     * file.  Reads one or two random ranges of the sstable, and checks the cursor read against the
     * iterator read of the same ranges.  A range can start at the minimum token, end at the minimum
     * token (the end of the ring), have a bound between two partitions, or touch the next range.
     *
     * @return false when the sstable has too few partitions for a range that leaves some out
     */
    private static boolean assertBoundedCursorReadMatchesIterator(SSTableReader sstable, Random random) throws Exception
    {
        List<Token> tokens = new ArrayList<>();
        try (KeyIterator keys = sstable.keyIterator())
        {
            while (keys.hasNext())
                tokens.add(keys.next().getToken());
        }
        int n = tokens.size();
        if (n < 2)
            return false;
        // A range (left, right] selects the partitions after left, up to and including right.  Index -1
        // is the minimum token, before every partition.
        List<Range<Token>> ranges = new ArrayList<>();
        int left = random.nextInt(n) - 1;
        int right = left + 1 + random.nextInt(n - 1 - left);
        ranges.add(new Range<>(lowerBound(sstable, tokens, left, random), upperBound(sstable, tokens, right, random)));
        // a second range after the first, that starts where the first ends or one partition later
        int secondLeft = right + random.nextInt(2);
        if (secondLeft + 1 < n && random.nextBoolean())
        {
            int secondRight = secondLeft + 1 + random.nextInt(n - 1 - secondLeft);
            // a second range that starts at the end of the first takes the same bound, so the two do not overlap
            Token secondLower = secondLeft == right ? ranges.get(0).right : lowerBound(sstable, tokens, secondLeft, random);
            ranges.add(new Range<>(secondLower, upperBound(sstable, tokens, secondRight, random)));
        }
        // a range that covers every partition would not test the bounds
        if (left == -1 && right == n - 1 && ranges.size() == 1)
            ranges.set(0, new Range<>(tokens.get(0), ranges.get(0).right));
        List<String> records = CursorReadRecords.cursorRecordsMatchingIterator(sstable, ranges);
        assertTrue("the ranges " + ranges + " of " + sstable + " selected no partition", !records.isEmpty() && records.get(0).startsWith("P "));
        return true;
    }

    /** The left bound of a range that starts after partition {@code index}: its token, or a token before the next partition. */
    private static Token lowerBound(SSTableReader sstable, List<Token> tokens, int index, Random random)
    {
        if (index < 0)
            return sstable.getPartitioner().getMinimumToken();
        return random.nextBoolean() ? tokens.get(index) : sstable.getPartitioner().midpoint(tokens.get(index), tokens.get(index + 1));
    }

    /** The right bound of a range that ends at partition {@code index}: its token, a token before the next partition, or the end of the ring. */
    private static Token upperBound(SSTableReader sstable, List<Token> tokens, int index, Random random)
    {
        if (index == tokens.size() - 1)
            return random.nextBoolean() ? tokens.get(index) : sstable.getPartitioner().getMinimumToken();
        return random.nextBoolean() ? tokens.get(index) : sstable.getPartitioner().midpoint(tokens.get(index), tokens.get(index + 1));
    }

    /**
     * Compares the two paths over all the live sstables but one.  The sstable left out overlaps the
     * others, so the purge decisions must check its timestamps.
     */
    private void assertCursorMatchesIteratorOnSubset(ColumnFamilyStore cfs, Random workload) throws Exception
    {
        List<SSTableReader> live = new ArrayList<>(cfs.getLiveSSTables());
        if (live.size() < 3)
            return;
        live.sort(Comparator.comparing(sstable -> sstable.descriptor.id, SSTableIdFactory.COMPARATOR));
        live.remove(workload.nextInt(live.size()));
        long now = FBUtilities.nowInSeconds() + cfs.metadata().params.gcGraceSeconds + SOAK_TTL_SECONDS + 1;
        assertCursorMatchesIterator(cfs, new HashSet<>(live), taskWithFixedNow(now), now);
    }

    /** Generates a random table restricted to the surface the cursor pipeline supports. */
    private static TableMetadata generateSupportedMetadata(long seed, JavaRandom qtRandom, Random workload, boolean forceComplexColumns)
    {
        // Every example shares KEYSPACE. The user types are created with IF NOT EXISTS, so a name reused
        // by a later example would bind it to an earlier type of another shape, and a reused table name
        // fails the CREATE TABLE. The seed suffix keeps names apart across examples without drawing from
        // the random source, so a replayed seed still generates the same schema apart from the names.
        String suffix = seedSuffix(seed);
        Gen<String> udtName = Generators.unique(IDENTIFIER_GEN).map(name -> name + suffix);
        // Not Generators.unique: a redraw of the schema could then draw the name again, and the draws
        // would no longer match the default table name generator's.
        Gen<String> tableName = IDENTIFIER_GEN.map(name -> name + suffix);
        TypeGenBuilder safePrimary = AbstractTypeGenerators.withoutUnsafeEquality().withUDTNames(udtName);
        // one example in two draws its regular columns as non-frozen collections and UDTs, two or more of
        // them, so a row often holds several complex columns with different deletions.  The first examples
        // of a run always do, so each timestamp range meets them.
        boolean complexRegularColumns = workload.nextBoolean() || forceComplexColumns;
        TableMetadata metadata;
        do
        {
            // clustering width: usually 0-3, one draw in four at 33-36 to exercise a second value header
            int clusteringColumns = workload.nextInt(4) == 0 ? 33 + workload.nextInt(4)
                                                             : workload.nextInt(4);
            // the first examples of a run also get static complex columns, so each run writes them
            if (forceComplexColumns)
                clusteringColumns = Math.max(1, clusteringColumns);
            metadata = new TableMetadataBuilder()
                       .withKeyspaceName(KEYSPACE)
                       .withTableName(tableName)
                       .withTableKinds(TableMetadata.Kind.REGULAR)
                       .withKnownMemtables()
                       .withDefaultTypeGen(AbstractTypeGenerators.builder().withoutEmpty()
                                                                 .withMaxDepth(2)
                                                                 .withDefaultSetKey(safePrimary)
                                                                 .withoutTypeKinds(AbstractTypeGenerators.TypeKind.COUNTER)
                                                                 .withUDTNames(udtName))
                       .withPartitionColumnsBetween(1, 2)
                       .withPrimaryColumnTypeGen(new TypeGenBuilder(safePrimary).withMaxDepth(1))
                       .withClusteringColumnsCount(clusteringColumns)
                       .withRegularColumnTypeGen(complexRegularColumns ? complexTypes(safePrimary, udtName) : null)
                       .withRegularColumnsBetween(complexRegularColumns ? 2 : 1, 5)
                       .withStaticColumnTypeGen(forceComplexColumns ? complexTypes(safePrimary, udtName) : null)
                       .withStaticColumnsBetween(forceComplexColumns ? 1 : 0, 2)
                       .build(qtRandom);
        }
        // reject unsupported metadata, and invalid CQL: static columns require clustering columns.  The first
        // examples also need a static column without a UDT, the only kind SchemaChange can drop and add again.
        while (CursorCompactor.unsupportedMetadata(metadata)
               || (metadata.clusteringColumns().isEmpty() && !metadata.staticColumns().isEmpty())
               || (forceComplexColumns && !hasStaticWithoutUDT(metadata)));

        return metadata;
    }

    private static boolean hasStaticWithoutUDT(TableMetadata metadata)
    {
        for (ColumnMetadata column : metadata.staticColumns())
            if (column.type.expandUserTypes().equals(column.type))
                return true;
        return false;
    }

    /** Non-frozen sets, lists, maps and UDTs; their elements and fields are frozen. */
    private static TypeGenBuilder complexTypes(TypeGenBuilder setKeys, Gen<String> udtName)
    {
        return AbstractTypeGenerators.builder()
                                     .withoutEmpty()
                                     .withMaxDepth(2)
                                     .withDefaultSetKey(setKeys)
                                     .withTypeKinds(AbstractTypeGenerators.TypeKind.SET, AbstractTypeGenerators.TypeKind.LIST,
                                                    AbstractTypeGenerators.TypeKind.MAP, AbstractTypeGenerators.TypeKind.UDT)
                                     .withMultiCell(true)
                                     .withUDTNames(udtName);
    }

    /**
     * One example in three writes empty values to the non-key columns whose types allow them.  The
     * schema keeps {@code withoutEmpty()}: CREATE TYPE rejects a field of type {@code empty} as a
     * non-frozen UDT.
     */
    private static boolean allowsEmptyValues(long seed)
    {
        return Math.floorMod(seed, 3) == 0;
    }

    private static String seedSuffix(long seed)
    {
        return "_" + Long.toHexString(seed);
    }

    /**
     * The examples of one run share KEYSPACE, so their table names must differ, or a later CREATE TABLE
     * fails. Generates the schemas of a run without running the examples.
     */
    @Test
    public void tableNamesDifferAcrossTheExamplesOfARun() throws Throwable
    {
        Set<String> names = new HashSet<>();
        new SeedRunner(EXAMPLES).withFixedSeed(TABLE_NAME_RUN_SEED).run((seed, exampleIndex) -> {
            TableMetadata metadata = generateSupportedMetadata(seed, new JavaRandom(seed), new Random(seed), exampleIndex < DifferentialTimestamps.Range.values().length);
            assertTrue("seed " + seed + " generated a table name an earlier example of the run already used: " +
                       metadata.name, names.add(metadata.name));
            assertTrue("seed " + seed + " generated a table name without its seed suffix: " + metadata.name,
                       metadata.name.endsWith(seedSuffix(seed)));
        });
        assertEquals(EXAMPLES, names.size());
    }

    /** The run seed of the Jenkins failure on CREATE TABLE of an existing table. */
    private static final long TABLE_NAME_RUN_SEED = 1792740226203L;

    /** Appends {@code columns[i].name}, joined by separator. */
    private static void appendNames(StringBuilder sb, List<ColumnMetadata> columns, String separator)
    {
        for (int i = 0; i < columns.size(); i++)
        {
            if (i > 0) sb.append(separator);
            sb.append(columns.get(i).name.toCQLString());
        }
    }

    /** Appends "name = ?" equality predicates over columns, joined by separator. */
    private static void appendEqPredicates(StringBuilder sb, List<ColumnMetadata> columns, String separator)
    {
        for (int i = 0; i < columns.size(); i++)
        {
            if (i > 0) sb.append(separator);
            sb.append(columns.get(i).name.toCQLString()).append(" = ?");
        }
    }

    /** Appends {@code count} "?" placeholders, joined by ", ". */
    private static void appendPlaceholders(StringBuilder sb, int count)
    {
        for (int i = 0; i < count; i++)
        {
            if (i > 0) sb.append(", ");
            sb.append('?');
        }
    }

    private static String insertStmt(TableMetadata metadata)
    {
        List<ColumnMetadata> cols = ImmutableList.copyOf(metadata.allColumnsInSelectOrder());
        StringBuilder sb = new StringBuilder("INSERT INTO ").append(metadata).append(" (");
        appendNames(sb, cols, ", ");
        sb.append(") VALUES (");
        appendPlaceholders(sb, cols.size());
        return sb.append(')').toString();
    }

    /** INSERT of the primary key and {@code columns}. */
    private static String partialInsertStmt(TableMetadata metadata, List<ColumnMetadata> columns)
    {
        List<ColumnMetadata> names = new ArrayList<>(primaryKeyColumns(metadata));
        names.addAll(columns);
        StringBuilder sb = new StringBuilder("INSERT INTO ").append(metadata).append(" (");
        appendNames(sb, names, ", ");
        sb.append(") VALUES (");
        appendPlaceholders(sb, names.size());
        return sb.append(')').toString();
    }

    /** INSERT binding only the primary key columns: row liveness without any cells. */
    private static String pkOnlyInsertStmt(TableMetadata metadata)
    {
        List<ColumnMetadata> keys = primaryKeyColumns(metadata);
        StringBuilder sb = new StringBuilder("INSERT INTO ").append(metadata).append(" (");
        appendNames(sb, keys, ", ");
        sb.append(") VALUES (");
        appendPlaceholders(sb, keys.size());
        return sb.append(')').toString();
    }

    /** UPDATE setting every regular column: cells without primary-key liveness. */
    private static String updateStmt(TableMetadata metadata, List<ColumnMetadata> regularColumns, String using)
    {
        StringBuilder sb = new StringBuilder("UPDATE ").append(metadata).append(using).append(" SET ");
        appendEqPredicates(sb, regularColumns, ", ");
        sb.append(" WHERE ");
        appendEqPredicates(sb, primaryKeyColumns(metadata), " AND ");
        return sb.toString();
    }

    private static Object[] updateParams(ByteBuffer[] row, List<ColumnMetadata> regularColumns,
                                         Map<String, Integer> selectOrderIndex, int primaryColumnCount)
    {
        Object[] params = new Object[regularColumns.size() + primaryColumnCount];
        for (int i = 0; i < regularColumns.size(); i++)
            params[i] = row[selectOrderIndex.get(regularColumns.get(i).name.toString())];
        for (int i = 0; i < primaryColumnCount; i++)
            params[regularColumns.size() + i] = row[i];
        return params;
    }

    /** DELETE col1, col2 FROM t WHERE first {@code keyColumnCount} primary key columns bound. */
    private static String cellDeleteStmt(TableMetadata metadata, List<ColumnMetadata> columns, int keyColumnCount, String using)
    {
        StringBuilder sb = new StringBuilder("DELETE ");
        appendNames(sb, columns, ", ");
        sb.append(" FROM ").append(metadata).append(using).append(" WHERE ");
        appendEqPredicates(sb, primaryKeyColumns(metadata).subList(0, keyColumnCount), " AND ");
        return sb.toString();
    }

    /**
     * DELETE with equality on the partition key plus the first {@code eqDepth} clustering
     * columns, and a single-sided {@code op} bound on clustering column {@code eqDepth}.
     */
    private static String rangeDeleteStmt(TableMetadata metadata, int eqDepth, String op, String using)
    {
        StringBuilder sb = new StringBuilder("DELETE FROM ").append(metadata).append(using).append(" WHERE ");
        List<ColumnMetadata> keys = primaryKeyColumns(metadata);
        int partitionColumnCount = metadata.partitionKeyColumns().size();
        int bound = partitionColumnCount + eqDepth;
        appendEqPredicates(sb, keys.subList(0, bound), " AND ");
        sb.append(" AND ").append(keys.get(bound).name.toCQLString()).append(' ').append(op).append(" ?");
        return sb.toString();
    }

    private static List<ColumnMetadata> primaryKeyColumns(TableMetadata metadata)
    {
        return ImmutableList.<ColumnMetadata>builder()
                            .addAll(metadata.partitionKeyColumns())
                            .addAll(metadata.clusteringColumns())
                            .build();
    }

    private static List<ColumnMetadata> randomSubset(List<ColumnMetadata> columns, Random workload)
    {
        List<ColumnMetadata> shuffled = new ArrayList<>(columns);
        Collections.shuffle(shuffled, workload);
        return shuffled.subList(0, 1 + workload.nextInt(shuffled.size()));
    }

    /** DELETE with the first {@code keyColumnCount} primary key columns bound (partition or full row). */
    private static String deleteStmt(TableMetadata metadata, int keyColumnCount, String using)
    {
        StringBuilder sb = new StringBuilder("DELETE FROM ").append(metadata).append(using).append(" WHERE ");
        appendEqPredicates(sb, primaryKeyColumns(metadata).subList(0, keyColumnCount), " AND ");
        return sb.toString();
    }

    /**
     * The USING clause of a write, with a leading space, or "" when it has neither a timestamp nor a TTL.
     * A null timestamp leaves the timestamp to the server clock.
     */
    private static String using(Long timestamp, Integer ttl)
    {
        if (timestamp == null && ttl == null)
            return "";
        StringBuilder sb = new StringBuilder(" USING ");
        if (timestamp != null)
            sb.append("TIMESTAMP ").append(timestamp);
        if (timestamp != null && ttl != null)
            sb.append(" AND ");
        if (ttl != null)
            sb.append("TTL ").append(ttl);
        return sb.toString();
    }

    /** SELECT of {@code columns} at one fully-bound primary key. */
    private static String selectStmt(TableMetadata metadata, List<ColumnMetadata> columns)
    {
        StringBuilder sb = new StringBuilder("SELECT ");
        appendNames(sb, columns, ", ");
        sb.append(" FROM ").append(metadata).append(" WHERE ");
        appendEqPredicates(sb, primaryKeyColumns(metadata), " AND ");
        return sb.toString();
    }

    private static Object[] prepend(Object first, Object[] rest)
    {
        Object[] all = new Object[rest.length + 1];
        all[0] = first;
        System.arraycopy(rest, 0, all, 1, rest.length);
        return all;
    }

    /** Content hash of a row's primary key, stable across writes that share it. */
    private static int primaryKeyHash(ByteBuffer[] row, int primaryColumnCount)
    {
        return Arrays.hashCode(Arrays.copyOf(row, primaryColumnCount));
    }

    /** Whether this row's partition key is one of the wide partition keys. */
    private static boolean inWidePartition(ByteBuffer[] row, List<ByteBuffer[]> widePartitionKeys, int partitionColumnCount)
    {
        for (ByteBuffer[] key : widePartitionKeys)
        {
            boolean same = true;
            for (int i = 0; i < partitionColumnCount && same; i++)
                same = row[i].equals(key[i]);
            if (same)
                return true;
        }
        return false;
    }

    /** One example's schema-derived statements and generated workload. */
    private final class Example
    {
        private final TableMetadata metadata;
        private final JavaRandom qtRandom;
        private final Random workload;
        private final Gen<ByteBuffer[]> dataGen;

        private final int partitionColumnCount;
        private final int clusteringColumnCount;
        private final int primaryColumnCount;

        private final String insertStmt;
        /** the timestamps of the writes that do not take a pool timestamp */
        private final DifferentialTimestamps timestamps;

        /** select-order index of every column, for UPDATE/cell-delete binding */
        private final Map<String, Integer> selectOrderIndex = new HashMap<>();
        private final List<ColumnMetadata> regularColumns;
        private final List<ColumnMetadata> staticColumns;
        private final boolean hasMultiCellColumn;
        /** Empty values for the elements and fields inside a collection or UDT, when the example allows them. */
        private final Gen<ValueDomain> elementValueDomains;

        private final List<ByteBuffer[]> rows = new ArrayList<>();
        // partition-delete victims are drawn from here, not from `rows`, to keep wide partitions indexable
        private final List<ByteBuffer[]> narrowPartitionRows = new ArrayList<>();

        private final int rounds;
        /** which round wins the designated tie */
        private final int tieWinnerOffset;
        private final long tieTimestamp;
        private final ByteBuffer[] tieKey;
        private final List<ByteBuffer[]> tieWrites = new ArrayList<>();
        /**
         * The columns that no schema change drops, from {@code maybeWriteDeletionAtMinTimestamp}:
         * <ul>
         *   <li>the column with the LIVE deletion and no cells.  A drop removes it on read, so the input no longer
         *       holds that shape;</li>
         *   <li>a column that holds the only real deletion of a row.  A drop of one would leave a row that the
         *       reader skips as empty; see {@link DifferentialTimestamps#next()}.</li>
         * </ul>
         */
        private final Set<String> onlyDeletionColumns = new HashSet<>();
        /** The partition keys of the rows that {@code maybeWriteDeletionAtMinTimestamp} writes, which are not in {@code rows}. */
        private final Set<List<ByteBuffer>> usedPartitionKeys = new HashSet<>();
        /** Every column the example dropped, including those added again. */
        private final Set<String> droppedColumns = new HashSet<>();
        /** The columns dropped after the last round and not added again; assertDesignatedTieResolved skips them. */
        private final Set<String> droppedAfterLastRound = new HashSet<>();

        private final int widePartitionCount;
        // a whole generated row, of which only the leading partitionColumnCount components are ever read
        private final List<ByteBuffer[]> widePartitionKeys = new ArrayList<>();
        private final int widePartitionRowsPerRound;
        private final int columnIndexSizeKiB;

        Example(TableMetadata metadata, JavaRandom qtRandom, Random workload, DifferentialTimestamps timestamps, boolean allowEmpty)
        {
            this.timestamps = timestamps;
            this.metadata = metadata;
            this.qtRandom = qtRandom;
            this.workload = workload;

            // ~12% of non-key values are null: cell tombstones on simple columns, empty buffers on clustering columns.
            // When the example allows it, ~10% more are empty values, for the types that allow them.
            Gen<ValueDomain> valueDomains = SourceDSL.integers().between(0, 99)
                                                     .map(i -> i < 12 ? ValueDomain.NULL
                                                                      : allowEmpty && i < 22 ? ValueDomain.EMPTY_BYTES
                                                                                             : ValueDomain.NORMAL);
            this.dataGen = CassandraGenerators.data(metadata, valueDomains);

            this.partitionColumnCount = metadata.partitionKeyColumns().size();
            this.clusteringColumnCount = metadata.clusteringColumns().size();
            this.primaryColumnCount = partitionColumnCount + clusteringColumnCount;
            this.insertStmt = insertStmt(metadata);

            Iterator<ColumnMetadata> it = metadata.allColumnsInSelectOrder();
            for (int i = 0; it.hasNext(); i++)
                selectOrderIndex.put(it.next().name.toString(), i);
            this.regularColumns = ImmutableList.copyOf(metadata.regularColumns());
            this.staticColumns = ImmutableList.copyOf(metadata.staticColumns());
            boolean multiCell = false;
            for (ColumnMetadata column : metadata.regularAndStaticColumns())
                multiCell |= column.type.isMultiCell();
            this.hasMultiCellColumn = multiCell;
            this.elementValueDomains = allowEmpty ? SourceDSL.integers().between(0, 99).map(i -> i < 15 ? ValueDomain.EMPTY_BYTES : ValueDomain.NORMAL)
                                                  : null;

            this.rounds = 2 + workload.nextInt(3); // 2-4 sstables
            this.tieWinnerOffset = workload.nextInt(rounds);

            // one deterministic cross-sstable same-timestamp tie per example: the same primary key written
            // once per round with fresh values at one timestamp, so the tie-break is reached in every example.
            // Long.MAX_VALUE is above every other timestamp of the example, so no other write shadows the tie.
            this.tieTimestamp = Long.MAX_VALUE;
            // no value domain: every tie candidate is a live cell, so the value comparison alone decides the winner
            Gen<ByteBuffer[]> tieDataGen = CassandraGenerators.data(metadata, null);
            this.tieKey = tieDataGen.generate(qtRandom);
            for (int round = 0; round < rounds; round++)
            {
                ByteBuffer[] tieRow = tieDataGen.generate(qtRandom);
                System.arraycopy(tieKey, 0, tieRow, 0, primaryColumnCount);
                tieWrites.add(tieRow);
            }
            arrangeTieWinnersAcrossRounds();

            // wide partitions: a partition key many rows share, written every round so the partition grows wide
            // enough to get a row index. Skipped without a clustering, since then every partition holds one row.
            this.widePartitionCount = clusteringColumnCount == 0 ? 0 : 1 + workload.nextInt(2);
            for (int i = 0; i < widePartitionCount; i++)
                widePartitionKeys.add(dataGen.generate(qtRandom));
            this.widePartitionRowsPerRound = widePartitionCount == 0 ? 0
                                   : WIDE_PARTITION_ROWS_PER_ROUND_MIN
                                     + workload.nextInt(WIDE_PARTITION_ROWS_PER_ROUND_MAX - WIDE_PARTITION_ROWS_PER_ROUND_MIN + 1);
            this.columnIndexSizeKiB = COLUMN_INDEX_SIZES_KIB[workload.nextInt(COLUMN_INDEX_SIZES_KIB.length)];
        }

        /** Spreads each column's winning value across rounds, so no "always keep sstable k" rule can pass. */
        private void arrangeTieWinnersAcrossRounds()
        {
            for (int c = 0; c < regularColumns.size(); c++)
            {
                int valueIndex = selectOrderIndex.get(regularColumns.get(c).name.toString());
                int winner = (c + tieWinnerOffset) % rounds;
                for (int round = 0; round < rounds; round++)
                {
                    if (round != winner
                        && ByteBufferUtil.compareUnsigned(tieWrites.get(round)[valueIndex],
                                                          tieWrites.get(winner)[valueIndex]) > 0)
                    {
                        ByteBuffer greater = tieWrites.get(round)[valueIndex];
                        tieWrites.get(round)[valueIndex] = tieWrites.get(winner)[valueIndex];
                        tieWrites.get(winner)[valueIndex] = greater;
                    }
                }
            }
        }

        /** Writes the whole workload: one round per input sstable, each round flushed. */
        void writeRounds(SchemaChange schemaChange) throws Throwable
        {
            for (int round = 0; round < rounds; round++)
            {
                schemaChange.maybeDropAndAddBeforeRound(round);
                if (hasMultiCellColumn)
                    maybeWriteDeletionAtMinTimestamp();
                writeInserts();
                schemaChange.maybeDropAndAddAfterInserts(round);
                writeComplexColumnWrites();
                writeWidePartitionRows();
                writeRowDeletes();
                writeRangeDeletes();
                writeCellDeletes();
                maybeWritePartitionDelete();

                // the designated tie: the same primary key, the same timestamp, fresh values, once per round
                execute(insertStmt + " USING TIMESTAMP " + tieTimestamp, (Object[]) tieWrites.get(round));

                flush(KEYSPACE, metadata.name);
            }
        }

        private void writeInserts() throws Throwable
        {
            // watermark at round start: the explicit-timestamp branch overwrites only keys from earlier rounds,
            // so its tie forms across sstables rather than inside one memtable
            int rowsBeforeThisRound = rows.size();
            int inserts = 15 + workload.nextInt(26); // 15-40 rows
            for (int i = 0; i < inserts; i++)
                writeOneInsert(rowsBeforeThisRound);
        }

        private void writeOneInsert(int rowsBeforeThisRound) throws Throwable
        {
            ByteBuffer[] row = generateRowWithLegalClustering(dataGen, qtRandom,
                                                              partitionColumnCount, primaryColumnCount);
            boolean overwrite = !rows.isEmpty() && workload.nextInt(100) < 30;
            // a separate draw: keeps only the partition key, putting a few rows into an ordinary partition
            boolean sharePartition = !overwrite && !rows.isEmpty() && clusteringColumnCount > 0
                                     && workload.nextInt(100) < 20;
            if (overwrite)
            {
                // overwrite: keep a previously used primary key with fresh non-key values, so the merge reconciles
                ByteBuffer[] prev = rows.get(workload.nextInt(rows.size()));
                System.arraycopy(prev, 0, row, 0, primaryColumnCount);
            }
            else if (sharePartition)
            {
                ByteBuffer[] prev = rows.get(workload.nextInt(rows.size()));
                System.arraycopy(prev, 0, row, 0, partitionColumnCount);
            }

            int mode = workload.nextInt(100);
            writeGeneratedRow(row, mode, overwrite, rowsBeforeThisRound);
            rows.add(row);
            if (!inWidePartition(row, widePartitionKeys, partitionColumnCount))
                narrowPartitionRows.add(row);
        }

        /** The primary key, then the values of {@code columns}, for {@link #partialInsertStmt}. */
        private Object[] partialInsertParams(ByteBuffer[] row, List<ColumnMetadata> columns)
        {
            Object[] params = Arrays.copyOf(row, primaryColumnCount + columns.size(), Object[].class);
            for (int i = 0; i < columns.size(); i++)
                params[primaryColumnCount + i] = row[selectOrderIndex.get(columns.get(i).name.toString())];
            return params;
        }

        /** Writes one generated row: an explicit-timestamp collision, or one of the four shapes {@code mode} selects. */
        private void writeGeneratedRow(ByteBuffer[] row, int mode, boolean overwrite, int rowsBeforeThisRound)
        throws Throwable
        {
            if (overwrite && rowsBeforeThisRound > 0 && workload.nextInt(100) < 40)
            {
                // explicit-timestamp collision: re-keyed onto an earlier round's row and stamped from a
                // pool offset derived from the key, so two pooled writes to one key land on the same timestamp
                ByteBuffer[] prev = rows.get(workload.nextInt(rowsBeforeThisRound));
                System.arraycopy(prev, 0, row, 0, primaryColumnCount);
                long ts = TIE_POOL_BASE + Math.floorMod(primaryKeyHash(row, primaryColumnCount), TIE_POOL_WIDTH);
                execute(insertStmt + " USING TIMESTAMP " + ts, (Object[]) row);
            }
            else if (mode < 15 && !regularColumns.isEmpty())
            {
                // UPDATE: writes cells without primary-key liveness (different row flags)
                execute(updateStmt(metadata, regularColumns, using(timestamps.next(), null)),
                        updateParams(row, regularColumns, selectOrderIndex, primaryColumnCount));
            }
            else if (mode < 22)
            {
                // primary-key-only INSERT: row liveness with zero cells
                execute(pkOnlyInsertStmt(metadata) + using(timestamps.next(), null), (Object[]) Arrays.copyOf(row, primaryColumnCount));
            }
            else if (mode < 30)
            {
                // long TTL: liveness info with ttl + expiration far from the runs
                execute(insertStmt + using(timestamps.next(), SOAK_TTL_SECONDS), (Object[]) row);
            }
            else if (mode < 45 && !regularColumns.isEmpty())
            {
                // INSERT of some regular columns only: the collections it leaves out get no deletion, so the
                // merged row can hold a deletion on one collection and not on another
                List<ColumnMetadata> subset = randomSubset(regularColumns, workload);
                execute(partialInsertStmt(metadata, subset) + using(timestamps.next(), null), partialInsertParams(row, subset));
            }
            else
            {
                execute(insertStmt + using(timestamps.next(), null), (Object[]) row);
            }
        }

        /**
         * Writes to non-frozen collections and UDTs at known rows, regular and static.  Each column draws
         * one write on its own, so a row with two such columns often has a deletion on only one of them.
         * An empty assignment writes a collection deletion and no cells.  An add or a field write writes
         * cells and no deletion.  An element or field delete writes a cell tombstone.
         */
        private void writeComplexColumnWrites() throws Throwable
        {
            // no draw for a schema without such columns, so seeds recorded before these writes still replay
            if (!hasMultiCellColumn)
                return;
            for (int i = 0; i < 4 && !rows.isEmpty(); i++)
            {
                ByteBuffer[] victim = rows.get(workload.nextInt(rows.size()));
                for (ColumnMetadata column : regularColumns)
                    maybeWriteComplexColumn(column, victim, primaryColumnCount);
                for (ColumnMetadata column : staticColumns)
                    maybeWriteComplexColumn(column, victim, partitionColumnCount);
            }
        }

        /**
         * One row per round with a NULL assignment at {@code Long.MIN_VALUE + 1} on one complex column, and
         * at {@code Long.MIN_VALUE + 3} on another.  The first deletion is at {@code Long.MIN_VALUE}, which
         * loses to LIVE.  The second is a real deletion, so the flush writes a deletion for every complex
         * column of the row, and the first column has a LIVE deletion and no cells.
         * <p>
         * Half the rows get primary key liveness at {@code Long.MIN_VALUE + 3}, and so does every row whose
         * second column was dropped before.  Such a column keeps its drop time, which can hide its deletion,
         * and then the row would hold only the first column, which the reader skips as empty and extended
         * verify rejects; see {@link DifferentialTimestamps#next()}.
         * <p>
         * In the other half the second column holds the only real deletion, so no schema change drops it.
         * It also gets a live cell at {@code Long.MIN_VALUE + 3}.  The compaction with purging drops the real deletion, and without the
         * cell both paths would write a row that holds only the first column and starts a row index block,
         * which readers skip as empty.  When both paths drop a complex column with a LIVE deletion and no
         * cells on purge, that cell must go.
         */
        private void maybeWriteDeletionAtMinTimestamp() throws Throwable
        {
            if ((timestamps.range() != DifferentialTimestamps.Range.NEAR_MIN && timestamps.range() != DifferentialTimestamps.Range.MIXED))
                return;
            List<ColumnMetadata> complex = new ArrayList<>();
            for (ColumnMetadata column : regularColumns)
                if (column.type.isMultiCell())
                    complex.add(column);
            if (complex.size() < 2)
                return;
            Collections.shuffle(complex, workload);
            // a column dropped earlier keeps its drop time, which hides the deletion at MIN on read
            int first = -1;
            for (int i = 0; i < complex.size() && first < 0; i++)
                if (!droppedColumns.contains(complex.get(i).name.toString()))
                    first = i;
            if (first < 0)
                return;
            Collections.swap(complex, 0, first);
            // a partition key no row uses, kept out of rows, so no later write or delete changes the row
            Object[] key = freshPartitionKey();
            if (key == null)
                return;
            String where = keyWhere(primaryColumnCount);
            execute("UPDATE " + metadata + using(Long.MIN_VALUE + 1, null) + " SET " + complex.get(0).name.toCQLString() + " = null" + where, key);
            onlyDeletionColumns.add(complex.get(0).name.toString());
            execute("UPDATE " + metadata + using(Long.MIN_VALUE + 3, null) + " SET " + complex.get(1).name.toCQLString() + " = null" + where, key);
            // a column dropped earlier keeps its drop time when added again, and can shadow the deletion
            if (workload.nextBoolean() || droppedColumns.contains(complex.get(1).name.toString()))
            {
                execute(pkOnlyInsertStmt(metadata) + using(Long.MIN_VALUE + 3, null), key);
            }
            else
            {
                onlyDeletionColumns.add(complex.get(1).name.toString());
                // a live cell above the deletion, which the purge keeps
                ColumnMetadata second = complex.get(1);
                String name = second.name.toCQLString();
                String using = using(Long.MIN_VALUE + 3, null);
                if (second.type.isUDT())
                {
                    UserType udt = (UserType) second.type;
                    execute("UPDATE " + metadata + using + " SET " + name + '.' + ColumnIdentifier.maybeQuote(udt.fieldName(0).toString()) +
                            " = ?" + where, prepend(generate(udt.type(0)), key));
                }
                else
                {
                    execute("UPDATE " + metadata + using + " SET " + name + " = " + name + " + ?" + where, prepend(generate(second.type), key));
                }
            }
        }

        /** A primary key whose partition key no row uses, or null if ten tries find none, as a small key type can. */
        private Object[] freshPartitionKey()
        {
            for (int attempt = 0; attempt < 10; attempt++)
            {
                ByteBuffer[] candidate = generateRowWithLegalClustering(dataGen, qtRandom, partitionColumnCount, primaryColumnCount);
                boolean used = false;
                for (ByteBuffer[] row : rows)
                    used |= Arrays.equals(row, 0, partitionColumnCount, candidate, 0, partitionColumnCount);
                for (ByteBuffer[] wide : widePartitionKeys)
                    used |= Arrays.equals(wide, 0, partitionColumnCount, candidate, 0, partitionColumnCount);
                used |= Arrays.equals(tieKey, 0, partitionColumnCount, candidate, 0, partitionColumnCount);
                if (!used && !usedPartitionKeys.contains(Arrays.asList(candidate).subList(0, partitionColumnCount)))
                {
                    usedPartitionKeys.add(new ArrayList<>(Arrays.asList(candidate).subList(0, partitionColumnCount)));
                    return Arrays.copyOf(candidate, primaryColumnCount);
                }
            }
            return null;
        }

        private void maybeWriteComplexColumn(ColumnMetadata column, ByteBuffer[] victim, int keyColumnCount) throws Throwable
        {
            if (!column.type.isMultiCell() || workload.nextInt(100) >= 50)
                return;
            String name = column.name.toCQLString();
            Long timestamp = timestamps.next();
            String using = using(timestamp, null);
            // one add or field write in five has a TTL.  It has expired at the fixed nowInSec of
            // assertCursorMatchesIteratorWithPurging.  CQL takes no TTL on a DELETE.
            String usingWithTtl = workload.nextInt(5) == 0 ? using(timestamp, SOAK_TTL_SECONDS) : using;
            Object[] key = Arrays.copyOf(victim, keyColumnCount);
            String where = keyWhere(keyColumnCount);
            AbstractType<?> type = column.type;
            if (type.isUDT())
            {
                UserType udt = (UserType) type;
                int field = workload.nextInt(udt.size());
                String fieldName = ColumnIdentifier.maybeQuote(udt.fieldName(field).toString());
                switch (workload.nextInt(4))
                {
                    case 0: // whole-value assignment: a deletion at ts - 1 and the new fields
                        execute("UPDATE " + metadata + using + " SET " + name + " = ?" + where, prepend(generate(type), key));
                        break;
                    case 1: // NULL assignment: a deletion at ts - 1 and no cells
                        execute("UPDATE " + metadata + using + " SET " + name + " = null" + where, key);
                        break;
                    case 2: // field write: a cell and no deletion
                        execute("UPDATE " + metadata + usingWithTtl + " SET " + name + '.' + fieldName + " = ?" + where,
                                prepend(generate(udt.type(field)), key));
                        break;
                    default: // field delete: a cell tombstone
                        execute("DELETE " + name + '.' + fieldName + " FROM " + metadata + using + where, key);
                }
                return;
            }
            CollectionType<?> collection = (CollectionType<?>) type;
            switch (workload.nextInt(4))
            {
                case 0: // empty assignment: a deletion at ts - 1 and no cells
                    execute("UPDATE " + metadata + using + " SET " + name + " = " +
                            (collection.kind == CollectionType.Kind.LIST ? "[]" : "{}") + where, key);
                    break;
                case 1: // NULL assignment: a deletion at ts - 1 and no cells
                    execute("UPDATE " + metadata + using + " SET " + name + " = null" + where, key);
                    break;
                case 2: // add: cells and no deletion.  Half the adds rewrite an element the row already holds.
                {
                    List<ByteBuffer> existing = existingElements(column, key, keyColumnCount);
                    ByteBuffer value = generate(type);
                    if (!existing.isEmpty() && workload.nextBoolean() && collection.kind != CollectionType.Kind.LIST)
                        value = rewriteExisting(collection, existing.get(workload.nextInt(existing.size())), value);
                    execute("UPDATE " + metadata + usingWithTtl + " SET " + name + " = " + name + " + ?" + where, prepend(value, key));
                    break;
                }
                default: // element delete: a cell tombstone, at an element the row holds when it has one
                {
                    List<ByteBuffer> existing = existingElements(column, key, keyColumnCount);
                    if (collection.kind == CollectionType.Kind.LIST)
                    {
                        if (existing.isEmpty())
                            return;
                        if (workload.nextBoolean())
                            execute("DELETE " + name + "[?] FROM " + metadata + using + where,
                                    prepend(workload.nextInt(existing.size()), key));
                        else
                            execute("UPDATE " + metadata + using + " SET " + name + " = " + name + " - ?" + where,
                                    prepend(collection.pack(List.of(existing.get(workload.nextInt(existing.size())))), key));
                        break;
                    }
                    AbstractType<?> keyType = collection.kind == CollectionType.Kind.MAP ? ((MapType<?, ?>) type).getKeysType()
                                                                                       : ((SetType<?>) type).getElementsType();
                    ByteBuffer element = !existing.isEmpty() && workload.nextInt(4) != 0
                                         ? existing.get(workload.nextInt(existing.size()))
                                         : generate(keyType);
                    execute("DELETE " + name + "[?] FROM " + metadata + using + where, prepend(element, key));
                }
            }
        }

        /** " WHERE k1 = ? AND ..." over the first {@code keyColumnCount} primary key columns. */
        private String keyWhere(int keyColumnCount)
        {
            StringBuilder sb = new StringBuilder(" WHERE ");
            appendEqPredicates(sb, primaryKeyColumns(metadata).subList(0, keyColumnCount), " AND ");
            return sb.toString();
        }

        /**
         * A random value of {@code type}.  When the example allows empty values, the elements and fields
         * inside it can be empty too.
         */
        private ByteBuffer generate(AbstractType<?> type)
        {
            return AbstractTypeGenerators.getTypeSupportWithNulls(type, elementValueDomains).bytesGen().generate(qtRandom);
        }

        /**
         * The set elements, the map keys or the list values that the row holds now, read with a SELECT.
         * Writes to them hit existing cell paths, so they shadow or overwrite cells in other sstables.
         */
        private List<ByteBuffer> existingElements(ColumnMetadata column, Object[] key, int keyColumnCount) throws Throwable
        {
            UntypedResultSet result = execute("SELECT " + column.name.toCQLString() + " FROM " + metadata + keyWhere(keyColumnCount) +
                                              (keyColumnCount < primaryColumnCount ? " LIMIT 1" : ""), key);
            if (result.isEmpty() || !result.one().has(column.name.toString()))
                return List.of();
            ByteBuffer value = result.one().getBytes(column.name.toString());
            CollectionType<?> collection = (CollectionType<?>) column.type;
            List<ByteBuffer> packed = collection.getSerializer().unpack(value);
            if (collection.kind != CollectionType.Kind.MAP)
                return packed;
            List<ByteBuffer> keys = new ArrayList<>();
            for (int i = 0; i < packed.size(); i += 2)
                keys.add(packed.get(i));
            return keys;
        }

        /** {@code value} with its first element replaced by {@code element}: for a map, the key only. */
        private ByteBuffer rewriteExisting(CollectionType<?> collection, ByteBuffer element, ByteBuffer value)
        {
            List<ByteBuffer> packed = new ArrayList<>(collection.getSerializer().unpack(value));
            if (packed.isEmpty())
                return value;
            packed.set(0, element);
            if (collection.kind == CollectionType.Kind.MAP)
                return collection.getSerializer().pack(packed.subList(0, 2));
            return collection.getSerializer().pack(List.of(element));
        }

        /** Writes the wide partition rows: one shared partition key, fresh clustering and values. */
        private void writeWidePartitionRows() throws Throwable
        {
            for (int i = 0; i < widePartitionRowsPerRound; i++)
            {
                ByteBuffer[] row = generateRowWithLegalClustering(dataGen, qtRandom,
                                                                  partitionColumnCount, primaryColumnCount);
                System.arraycopy(widePartitionKeys.get(workload.nextInt(widePartitionKeys.size())), 0, row, 0, partitionColumnCount);
                execute(insertStmt + using(timestamps.next(), null), (Object[]) row);
                rows.add(row);
            }
        }

        /** Writes row deletes against known keys. */
        private void writeRowDeletes() throws Throwable
        {
            for (int i = 0; i < 3 && !rows.isEmpty(); i++)
            {
                ByteBuffer[] victim = rows.get(workload.nextInt(rows.size()));
                // without a clustering column, a row delete is a partition delete
                Long timestamp = clusteringColumnCount == 0 ? timestamps.nextNonNegative() : timestamps.next();
                execute(deleteStmt(metadata, primaryColumnCount, using(timestamp, null)), (Object[]) Arrays.copyOf(victim, primaryColumnCount));
            }
        }

        /** Writes range deletes (clustering tables only): single-sided slices and clustering-prefix deletes. */
        private void writeRangeDeletes() throws Throwable
        {
            for (int i = 0; i < 2 && clusteringColumnCount > 0 && !rows.isEmpty(); i++)
            {
                ByteBuffer[] victim = rows.get(workload.nextInt(rows.size()));
                if (clusteringColumnCount >= 2 && workload.nextBoolean())
                {
                    // prefix delete: equality on a strict prefix of the clustering columns
                    int depth = 1 + workload.nextInt(clusteringColumnCount - 1);
                    execute(deleteStmt(metadata, partitionColumnCount + depth, using(timestamps.nextNonNegative(), null)),
                            (Object[]) Arrays.copyOf(victim, partitionColumnCount + depth));
                }
                else
                {
                    int eqDepth = workload.nextInt(clusteringColumnCount);
                    String op = new String[]{ ">=", ">", "<=", "<" }[workload.nextInt(4)];
                    execute(rangeDeleteStmt(metadata, eqDepth, op, using(timestamps.nextNonNegative(), null)),
                            (Object[]) Arrays.copyOf(victim, partitionColumnCount + eqDepth + 1));
                }
            }
        }

        /** Writes cell deletes: a random subset of regular columns at a known row, or occasionally a static cell. */
        private void writeCellDeletes() throws Throwable
        {
            for (int i = 0; i < 2 && !rows.isEmpty(); i++)
            {
                ByteBuffer[] victim = rows.get(workload.nextInt(rows.size()));
                if (!staticColumns.isEmpty() && workload.nextInt(100) < 30)
                {
                    ColumnMetadata col = staticColumns.get(workload.nextInt(staticColumns.size()));
                    execute(cellDeleteStmt(metadata, List.of(col), partitionColumnCount, using(timestamps.next(), null)),
                            (Object[]) Arrays.copyOf(victim, partitionColumnCount));
                }
                else
                {
                    List<ColumnMetadata> subset = randomSubset(regularColumns, workload);
                    execute(cellDeleteStmt(metadata, subset, primaryColumnCount, using(timestamps.next(), null)),
                            (Object[]) Arrays.copyOf(victim, primaryColumnCount));
                }
            }
        }

        /** Writes an occasional partition delete; wide partitions are excluded. */
        private void maybeWritePartitionDelete() throws Throwable
        {
            if (workload.nextInt(100) < 40 && !narrowPartitionRows.isEmpty())
            {
                ByteBuffer[] victim = narrowPartitionRows.get(workload.nextInt(narrowPartitionRows.size()));
                Long deletedAt = timestamps.nextNonNegative();
                execute(deleteStmt(metadata, partitionColumnCount, using(deletedAt, null)), (Object[]) Arrays.copyOf(victim, partitionColumnCount));
                // a write newer than the deletion, so the deletion does not win every merge in NEAR_MIN
                if (deletedAt != null && deletedAt < Long.MAX_VALUE - 1 && workload.nextBoolean())
                    execute(insertStmt + using(deletedAt + 1, null), (Object[]) victim);
            }
        }

        /** Asserts the greater raw value bytes won the same-timestamp tie on every simple regular column. */
        void assertDesignatedTieResolved() throws Throwable
        {
            List<ColumnMetadata> liveColumns = new ArrayList<>();
            for (ColumnMetadata col : regularColumns)
                if (!droppedAfterLastRound.contains(col.name.toString()))
                    liveColumns.add(col);
            // the primary key columns keep the select valid when every regular column was dropped
            List<ColumnMetadata> selected = new ArrayList<>(primaryKeyColumns(metadata));
            selected.addAll(liveColumns);
            UntypedResultSet tieResult = execute(selectStmt(metadata, selected),
                                                (Object[]) Arrays.copyOf(tieKey, primaryColumnCount));
            assertEquals("the designated tie row must survive compaction: it is written at Long.MAX_VALUE, " +
                         "so no other write or delete in this example can shadow it", 1, tieResult.size());
            UntypedResultSet.Row survivor = tieResult.one();
            // for a simple column, the cell with the greater value bytes wins a tie of equal timestamps;
            // complex columns are skipped, as they resolve per cell path (covered by the EdgeCase and Pathological tests)
            for (ColumnMetadata col : liveColumns)
            {
                if (col.isComplex())
                    continue;
                int valueIndex = selectOrderIndex.get(col.name.toString());
                ByteBuffer expected = tieWrites.get(0)[valueIndex];
                for (ByteBuffer[] candidate : tieWrites)
                    if (ByteBufferUtil.compareUnsigned(candidate[valueIndex], expected) > 0)
                        expected = candidate[valueIndex];
                assertEquals("the greater raw value bytes must win the same-timestamp tie on " + col.name +
                             " (" + tieWrites.size() + " candidates at timestamp " + tieTimestamp + ')',
                             expected, survivor.getBytes(col.name.toString()));
            }
        }
    }

    /**
     * Counts the kinds of non-frozen collection and UDT data in a set of sstables.  The run asserts
     * that each count is above zero, so a change to the generators cannot silently stop producing one
     * of them.
     */
    private static final class CollectionDataCounts
    {
        /** A complex deletion with no cells: an empty or NULL assignment. */
        private long complexDeletionWithoutCells;
        /** A complex deletion with cells: an assignment of a new value. */
        private long complexDeletionWithCells;
        /**
         * A complex column with a LIVE deletion and no cells.  {@code maybeWriteDeletionAtMinTimestamp} writes
         * a NULL assignment at {@code Long.MIN_VALUE + 1}, whose deletion at {@code Long.MIN_VALUE} loses to LIVE.
         */
        private long liveComplexColumnWithoutCells;
        /** A row with two or more complex columns, where only some have a complex deletion. */
        private long rowWithSomeComplexDeletions;
        /** A cell tombstone in a complex column: an element delete or a UDT field delete. */
        private long complexCellTombstones;
        /** A live cell in a non-frozen UDT: a field write or a whole-value assignment. */
        private long userTypeFieldCells;
        /** A complex column in a static row. */
        private long staticComplexColumns;
        /** A live cell with an empty value. */
        private long emptyValueCells;

        void add(SSTableReader sstable)
        {
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        add(partition.staticRow());
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            if (unfiltered.isRow())
                                add((Row) unfiltered);
                        }
                    }
                }
            }
        }

        private void add(Row row)
        {
            int complexColumns = 0;
            int complexDeletions = 0;
            for (ColumnData data : row)
            {
                if (data.column().isComplex())
                {
                    ComplexColumnData complex = (ComplexColumnData) data;
                    complexColumns++;
                    if (row.isStatic())
                        staticComplexColumns++;
                    DeletionTime deletion = complex.complexDeletion();
                    if (deletion.isLive())
                    {
                        if (complex.cellsCount() == 0)
                            liveComplexColumnWithoutCells++;
                    }
                    else
                    {
                        complexDeletions++;
                        if (complex.cellsCount() == 0)
                            complexDeletionWithoutCells++;
                        else
                            complexDeletionWithCells++;
                    }
                    for (Cell<?> cell : complex)
                    {
                        if (cell.isTombstone())
                            complexCellTombstones++;
                        else if (data.column().type instanceof UserType)
                            userTypeFieldCells++;
                        addValue(cell);
                    }
                }
                else
                {
                    addValue((Cell<?>) data);
                }
            }
            if (complexColumns >= 2 && complexDeletions > 0 && complexDeletions < complexColumns)
                rowWithSomeComplexDeletions++;
        }

        private void addValue(Cell<?> cell)
        {
            if (!cell.isTombstone() && cell.valueSize() == 0 && !cell.column().type.isValueLengthFixed())
                emptyValueCells++;
        }

        private Map<String, Long> counts()
        {
            Map<String, Long> counts = new LinkedHashMap<>();
            counts.put("complex deletion without cells", complexDeletionWithoutCells);
            counts.put("complex deletion with cells", complexDeletionWithCells);
            counts.put("complex column with a LIVE deletion and no cells", liveComplexColumnWithoutCells);
            counts.put("row with a complex deletion on some complex columns only", rowWithSomeComplexDeletions);
            counts.put("cell tombstone in a complex column", complexCellTombstones);
            counts.put("live cell in a non-frozen UDT", userTypeFieldCells);
            counts.put("complex column in a static row", staticComplexColumns);
            counts.put("live cell with an empty value", emptyValueCells);
            return counts;
        }

        void assertEachSeen(int examples, long startSeed)
        {
            for (Map.Entry<String, Long> count : counts().entrySet())
                assertTrue("no input sstable held a " + count.getKey() + " over " + examples + " examples (run seed " +
                           startSeed + "): the generators no longer write this kind of data", count.getValue() > 0);
        }

        @Override
        public String toString()
        {
            return counts().toString();
        }
    }

    /**
     * The schema changes of one example.  Every example drops a column at one round and adds it again with
     * the same type.  The drop comes before the writes of the round, or after its inserts, while the
     * memtable holds data.  Every example also drops a column after the last round.  A simple column is
     * not added again; a collection is, with no writes after the add.  A dropped collection is always
     * added again: without that the iterator path fails (CASSANDRA-21607, dropped column cells above the
     * drop time survive the read filter).
     * <p>
     * The first examples of a run, one for each timestamp range, choose a static column or a collection;
     * the other examples choose a simple column when the schema has one.  The drop timestamps are drawn
     * like the write timestamps, from a random source of their own, so a replayed seed writes the same
     * data.  Each kind of change is recorded in {@link #schemaChanges}.  The run asserts each kind that a
     * preferred column made possible, and the kinds that the first examples force.
     */
    private final class SchemaChange
    {
        private final Example example;
        private final Random random;
        private final DifferentialTimestamps dropTimestamps;
        private final boolean firstExamples;
        private final boolean preferStatic;
        private final int dropAndAddRound;
        private final boolean dropAndAddWithDataInMemtable;

        SchemaChange(Example example, long seed, int exampleIndex)
        {
            this.example = example;
            this.random = new Random(seed ^ 0xD20FL);
            this.dropTimestamps = DifferentialTimestamps.of(example.timestamps.range(), seed ^ 0xD20F7L);
            this.firstExamples = exampleIndex < DifferentialTimestamps.Range.values().length;
            this.preferStatic = firstExamples && exampleIndex % 2 == 0;
            this.dropAndAddWithDataInMemtable = firstExamples ? exampleIndex % 2 == 1 : random.nextBoolean();
            // with data in the memtable the drop can come in the first round
            this.dropAndAddRound = dropAndAddWithDataInMemtable ? random.nextInt(example.rounds)
                                                                : 1 + random.nextInt(example.rounds - 1);
        }

        void maybeDropAndAddBeforeRound(int round) throws Throwable
        {
            if (round == dropAndAddRound && !dropAndAddWithDataInMemtable)
                dropAndAdd();
        }

        void maybeDropAndAddAfterInserts(int round) throws Throwable
        {
            if (round == dropAndAddRound && dropAndAddWithDataInMemtable)
                dropAndAdd();
        }

        private void dropAndAdd() throws Throwable
        {
            ColumnMetadata column = choose(addable(), "dropped and added again");
            if (column == null)
                return;
            drop(column);
            add(column);
            schemaChanges.add(kind(column) + " dropped and added again");
            if (dropAndAddWithDataInMemtable)
                schemaChanges.add("a column dropped while the memtable holds data");
        }

        void dropAfterLastRound() throws Throwable
        {
            List<ColumnMetadata> candidates = new ArrayList<>();
            // a frozen type that holds a UDT can be dropped; it is not added again, so the drop record as a tuple does not matter
            for (ColumnMetadata column : example.metadata.regularAndStaticColumns())
                if (!column.type.isMultiCell() || column.type.expandUserTypes().equals(column.type))
                    candidates.add(column);
            ColumnMetadata column = choose(candidates, "dropped after the last round");
            if (column == null)
                return;
            drop(column);
            schemaChanges.add(kind(column) + " dropped after the last round");
            if (column.type.isMultiCell())
                add(column);
            else
                example.droppedAfterLastRound.add(column.name.toString());
            if (!column.type.expandUserTypes().equals(column.type))
                schemaChanges.add("a frozen UDT column dropped after the last round");
        }

        /**
         * Picks a static column or a collection in the first examples, and a simple column in the others,
         * when the schema has one; otherwise any candidate.
         */
        private ColumnMetadata choose(List<ColumnMetadata> candidates, String change)
        {
            if (candidates.isEmpty())
                return null;
            candidates = new ArrayList<>(candidates);
            candidates.removeIf(column -> example.onlyDeletionColumns.contains(column.name.toString()));
            if (candidates.isEmpty())
                return null;
            List<ColumnMetadata> preferred = new ArrayList<>();
            for (ColumnMetadata column : candidates)
                if (firstExamples ? (preferStatic ? column.isStatic() : column.type.isMultiCell() && !column.isStatic())
                                  : !column.type.isMultiCell())
                    preferred.add(column);
            List<ColumnMetadata> from = preferred.isEmpty() ? candidates : preferred;
            ColumnMetadata chosen = from.get(random.nextInt(from.size()));
            // the run must make each change that a preferred column made possible
            if (!preferred.isEmpty())
                requiredSchemaChanges.add(kind(chosen) + ' ' + change);
            return chosen;
        }

        /**
         * The columns that can be dropped and added again.  CQL cannot drop a non-frozen UDT, and a column of
         * a type that holds a UDT cannot be added again with the same type, as the drop records it as a tuple.
         */
        private List<ColumnMetadata> addable()
        {
            List<ColumnMetadata> addable = new ArrayList<>();
            for (ColumnMetadata column : example.metadata.regularAndStaticColumns())
                if (column.type.expandUserTypes().equals(column.type))
                    addable.add(column);
            return addable;
        }

        private String kind(ColumnMetadata column)
        {
            return (column.isStatic() ? "static " : "") + (column.type.isMultiCell() ? "collection" : "simple") + " column";
        }

        private void drop(ColumnMetadata column) throws Throwable
        {
            ColumnFamilyStore cfs = getColumnFamilyStore(KEYSPACE, example.metadata.name);
            Long timestamp = dropTimestamps.next();
            schemaChange("ALTER TABLE " + example.metadata + " DROP " + column.name.toCQLString() +
                         (timestamp == null ? "" : " USING TIMESTAMP " + timestamp));
            if (column.isStatic())
                schemaChanges.add("a static column dropped");
            example.droppedColumns.add(column.name.toString());
            long droppedTime = cfs.metadata().droppedColumns.get(column.name.bytes).droppedTime;
            logger.info("dropped {} at {}", column.name, droppedTime);
            long oldestWrite = Long.MAX_VALUE;
            for (SSTableReader sstable : cfs.getLiveSSTables())
                oldestWrite = Math.min(oldestWrite, sstable.getMinTimestamp());
            if (droppedTime > oldestWrite)
                schemaChanges.add("a drop above the oldest write in the sstables");
        }

        private void add(ColumnMetadata column) throws Throwable
        {
            schemaChange("ALTER TABLE " + example.metadata + " ADD " + column.name.toCQLString() + ' ' +
                         column.type.asCQL3Type() + (column.isStatic() ? " static" : ""));
        }
    }

    /** Chains seeds across examples so a failure reproduces. */
    private static final class SeedRunner
    {
        private static final long multiplier = 0x5DEECE66DL;
        private static final long addend = 0xBL;
        private static final long mask = (1L << 48) - 1;

        private long seed = CassandraRelevantProperties.TEST_DIFFERENTIAL_SEED.getLong(System.currentTimeMillis());
        /** The seed of example 0, which replays the whole run. */
        private long startSeed;
        private final int examples;

        SeedRunner(int examples)
        {
            this.examples = examples;
        }

        /** Plugs a failing seed in to reproduce it. */
        @SuppressWarnings("unused")
        SeedRunner withFixedSeed(long seed)
        {
            this.seed = seed;
            return this;
        }

        interface SeededTest
        {
            void run(long seed, int exampleIndex) throws Throwable;
        }

        void run(SeededTest test) throws Throwable
        {
            startSeed = seed;
            logger.info("randomizedDifferential run seed={} TIE_POOL_BASE={}; replay with -D{}={}",
                        startSeed, TIE_POOL_BASE, CassandraRelevantProperties.TEST_DIFFERENTIAL_SEED.getKey(), startSeed);
            for (int i = 0; i < examples; i++)
            {
                if (i > 0)
                    seed = (seed * multiplier + addend) & mask;
                try
                {
                    test.run(seed, i);
                }
                catch (AssumptionViolatedException a)
                {
                    // let an Assume skip stay a skip rather than a failure
                    throw a;
                }
                catch (Throwable t)
                {
                    // keep the cause's detail in the top-level message, the only one junit XML preserves reliably
                    // the first examples depend on their index as well as their seed, so replay the run up to this example
                    throw new AssertionError("Failure for seed " + seed + " (example " + i + "); replay with -D" +
                                             CassandraRelevantProperties.TEST_DIFFERENTIAL_SEED.getKey() + '=' + startSeed + " -D" +
                                             CassandraRelevantProperties.TEST_DIFFERENTIAL_EXAMPLES.getKey() + '=' + (i + 1) +
                                             " through test-isolated.sh or -Dtest.jvm.args: " + t.getMessage(), t);
                }
            }
        }
    }
}
