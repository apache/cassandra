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

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

/**
 * End-to-end tests of the time-driven levels of the unified compaction strategy. The data is written with explicit
 * timestamps that are at least 12 hours away from any bucket boundary, so that the results do not depend on timing.
 */
public class UnifiedCompactionTimeBucketsTest extends CQLTester
{
    private static final long DAY_MICROS = TimeUnit.DAYS.toMicros(1);

    @Test
    public void testTimeGroupsCompactSeparately() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, val text) WITH compaction = " +
                    "{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T2 until 1d; T100'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        disableCompaction();

        long now = Clock.Global.currentTimeMicros();
        long old = now - 10 * DAY_MICROS;
        for (int i = 0; i < 4; ++i)
        {
            execute("INSERT INTO %s (id, val) VALUES (?, ?) USING TIMESTAMP ?", 0, "old" + i, old);
            flush();
        }
        runBackgroundCompactions(cfs);
        // T100 needs 100 sstables to compact.
        assertEquals(4, cfs.getLiveSSTables().size());

        for (int i = 0; i < 4; ++i)
        {
            execute("INSERT INTO %s (id, val) VALUES (?, ?) USING TIMESTAMP ?", 0, "new" + i, now);
            flush();
        }
        assertEquals(8, cfs.getLiveSSTables().size());

        // The young sstables use T2 and are compacted together; the old ones are left alone.
        runBackgroundCompactions(cfs);
        assertEquals(5, cfs.getLiveSSTables().size());
        assertEquals(1, cfs.getLiveSSTables().stream().filter(sstable -> sstable.getMinTimestamp() == now).count());
        assertEquals(4, cfs.getLiveSSTables().stream().filter(sstable -> sstable.getMaxTimestamp() == old).count());
        assertRows(execute("SELECT val FROM %s WHERE id = 0"), row("new3"));
    }

    @Test
    public void testMajorAndForcedCompactionsPerTimeGroup() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, val text) WITH compaction = " +
                    "{'class': 'UnifiedCompactionStrategy', 'scaling_parameters': 'T4 until 1d; L10 every 1d'}");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        disableCompaction();

        long now = Clock.Global.currentTimeMicros();
        long today = now - Math.floorMod(now, DAY_MICROS);
        Set<Long> timestamps = Set.of(now,
                                      today - 3 * DAY_MICROS + TimeUnit.HOURS.toMicros(12),
                                      today - 4 * DAY_MICROS + TimeUnit.HOURS.toMicros(12));
        writeSSTablesPerTimestamp(timestamps, 2);
        assertEquals(6, cfs.getLiveSSTables().size());

        // Major compaction compacts each time group separately.
        compact();
        assertOneSSTablePerTimestamp(cfs, timestamps);

        // Ratios use the threshold of each level: the groups share level 0, but T4 and L10 have different thresholds.
        UnifiedCompactionStrategy strategy = getUnrepairedStrategy(cfs);
        double[] expected = strategy.getLevelsSnapshot().stream()
                                    .flatMapToDouble(l -> l.getSSTables().stream().mapToDouble(s -> strategy.getDensity(s) / l.max))
                                    .toArray();
        assertEquals(3, expected.length);
        assertArrayEquals(new double[]{ Arrays.stream(expected).average().getAsDouble() }, cfs.getPerLevelAvgDensityMaxDensityThresholdRatio(), 1e-9);
        assertArrayEquals(new double[]{ Arrays.stream(expected).max().getAsDouble() }, cfs.getPerLevelMaxDensityMaxDensityThresholdRatio(), 1e-9);

        // So does partition compaction.
        writeSSTablesPerTimestamp(timestamps, 2);
        assertEquals(9, cfs.getLiveSSTables().size());
        cfs.forceCompactionForKey(cfs.decorateKey(Int32Type.instance.decompose(0)));
        assertOneSSTablePerTimestamp(cfs, timestamps);

        // So does token range compaction.
        writeSSTablesPerTimestamp(timestamps, 2);
        assertEquals(9, cfs.getLiveSSTables().size());
        cfs.forceCompactionForTokenRange(Collections.singleton(new Range<>(cfs.getPartitioner().getMinimumToken(),
                                                                           cfs.getPartitioner().getMaximumTokenForSplitting())));
        assertOneSSTablePerTimestamp(cfs, timestamps);

        // User-defined compactions compact the given sstables together.
        Util.compact(cfs, cfs.getLiveSSTables());
        assertEquals(1, cfs.getLiveSSTables().size());
        assertRows(execute("SELECT id FROM %s"), row(1), row(0));
    }

    private void writeSSTablesPerTimestamp(Set<Long> timestamps, int count) throws Throwable
    {
        for (long timestamp : timestamps)
        {
            for (int i = 0; i < count; ++i)
            {
                execute("INSERT INTO %s (id, val) VALUES (?, ?) USING TIMESTAMP ?", 0, "v", timestamp);
                execute("INSERT INTO %s (id, val) VALUES (?, ?) USING TIMESTAMP ?", 1, "v", timestamp);
                flush();
            }
        }
    }

    private static void assertOneSSTablePerTimestamp(ColumnFamilyStore cfs, Set<Long> timestamps)
    {
        Collection<SSTableReader> live = cfs.getLiveSSTables();
        assertEquals(live.toString(), timestamps.size(), live.size());
        for (SSTableReader sstable : live)
            assertEquals(sstable.getMinTimestamp(), sstable.getMaxTimestamp());
        assertEquals(timestamps, live.stream().map(SSTableReader::getMinTimestamp).collect(Collectors.toSet()));
    }

    private static UnifiedCompactionStrategy getUnrepairedStrategy(ColumnFamilyStore cfs)
    {
        List<AbstractCompactionStrategy> unrepaired = cfs.getCompactionStrategyManager().getStrategies().get(1);
        assertEquals(1, unrepaired.size());
        return (UnifiedCompactionStrategy) unrepaired.get(0);
    }

    /**
     * Runs the background compactions the strategy selects on this thread until there are none left.
     */
    private static void runBackgroundCompactions(ColumnFamilyStore cfs)
    {
        UnifiedCompactionStrategy strategy = getUnrepairedStrategy(cfs);
        while (true)
        {
            Collection<AbstractCompactionTask> tasks = strategy.getNextBackgroundTasks(cfs.gcBefore(FBUtilities.nowInSeconds()));
            if (tasks.isEmpty())
                return;
            for (AbstractCompactionTask task : tasks)
                task.execute(ActiveCompactionsTracker.NOOP);
        }
    }
}
