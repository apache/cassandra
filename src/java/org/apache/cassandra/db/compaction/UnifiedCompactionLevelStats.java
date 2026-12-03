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
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import javax.management.openmbean.ArrayType;
import javax.management.openmbean.CompositeData;
import javax.management.openmbean.CompositeDataSupport;
import javax.management.openmbean.CompositeType;
import javax.management.openmbean.OpenDataException;
import javax.management.openmbean.OpenType;
import javax.management.openmbean.SimpleType;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.db.compaction.UnifiedCompactionStrategy.Level;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.apache.cassandra.db.compaction.UnifiedCompactionStrategy.MAX_LEVELS;

public class UnifiedCompactionLevelStats
{
    public final int[] sstableCount;
    public final long[] totalOnDiskSize;
    public final double[] avgTokenSpace;
    public final double[] maxDensityThreshold;
    public final double[] avgSize;
    public final double[] avgDensity;
    public final double[] avgDensityMaxDensityThresholdRatio;
    public final double[] maxDensityMaxDensityThresholdRatio;

    private static final String[] ITEM_NAMES = new String[]{ "sstable_count",
                                                             "total_on_disk_size",
                                                             "avg_token_space",
                                                             "max_density_threshold",
                                                             "avg_size",
                                                             "avg_density",
                                                             "avg_density_max_density_threshold_ratio",
                                                             "max_density_max_density_threshold_ratio" };

    private static final String[] ITEM_DESC = new String[]{ "sstable count for each UCS level",
                                                            "total size on disk for each UCS level",
                                                            "average of sstable covered token spaces in each level",
                                                            "the maximum density each level is allowed to hold",
                                                            "the average size of sstables in each level",
                                                            "the average density of sstables in each level",
                                                            "the ratio of avg density to the maximum density threshold of that level in each level",
                                                            "the ratio of maximum density to the maximum density threshold of that level in each level" };

    private static final OpenType<?>[] ITEM_TYPES;

    public static final CompositeType COMPOSITE_TYPE;

    static
    {
        try
        {
            ITEM_TYPES = new OpenType[]{ new ArrayType<int[]>(SimpleType.INTEGER, true),
                                         new ArrayType<long[]>(SimpleType.LONG, true),
                                         new ArrayType<double[]>(SimpleType.DOUBLE, true),
                                         new ArrayType<double[]>(SimpleType.DOUBLE, true),
                                         new ArrayType<double[]>(SimpleType.DOUBLE, true),
                                         new ArrayType<double[]>(SimpleType.DOUBLE, true),
                                         new ArrayType<double[]>(SimpleType.DOUBLE, true),
                                         new ArrayType<double[]>(SimpleType.DOUBLE, true) };

            COMPOSITE_TYPE = new CompositeType(UnifiedCompactionLevelStats.class.getName(),
                                               "UnifiedCompactionLevelStats",
                                               ITEM_NAMES,
                                               ITEM_DESC,
                                               ITEM_TYPES);
        }
        catch (OpenDataException e)
        {
            throw new RuntimeException(e);
        }
    }

    @VisibleForTesting
    UnifiedCompactionLevelStats(int[] sstableCount,
                                long[] totalOnDiskSize,
                                double[] avgTokenSpace,
                                double[] maxDensityThreshold,
                                double[] avgSize,
                                double[] avgDensity,
                                double[] avgDensityMaxDensityThresholdRatio,
                                double[] maxDensityMaxDensityThresholdRatio)
    {
        this.sstableCount = sstableCount;
        this.totalOnDiskSize = totalOnDiskSize;
        this.avgTokenSpace = avgTokenSpace;
        this.maxDensityThreshold = maxDensityThreshold;
        this.avgSize = avgSize;
        this.avgDensity = avgDensity;
        this.avgDensityMaxDensityThresholdRatio = avgDensityMaxDensityThresholdRatio;
        this.maxDensityMaxDensityThresholdRatio = maxDensityMaxDensityThresholdRatio;
    }

    static UnifiedCompactionLevelStats compute(Iterable<UnifiedCompactionStrategy> strategies)
    {
        int numberOfLevels = 0;
        int[] sstableCount = new int[MAX_LEVELS];
        long[] totalOnDiskSize = new long[MAX_LEVELS];
        double[] totalTokenSpace = new double[MAX_LEVELS];
        double[] totalDensity = new double[MAX_LEVELS];
        double[] maxDensity = new double[MAX_LEVELS];
        double[] maxDensityThreshold = new double[MAX_LEVELS];

        for (UnifiedCompactionStrategy strategy : strategies)
        {
            List<Level> levels = strategy.getLevelsSnapshot();
            numberOfLevels = Math.max(numberOfLevels, levels.size());

            for (int i = 0; i < levels.size(); i++)
            {
                Level level = levels.get(i);
                maxDensityThreshold[i] = Math.max(maxDensityThreshold[i], level.max);

                for (SSTableReader sstable : level.getSSTables())
                {
                    double density = strategy.getDensity(sstable);
                    sstableCount[i]++;
                    totalOnDiskSize[i] += sstable.onDiskLength();
                    totalTokenSpace[i] += tokenSpaceCoverage(strategy, sstable);
                    totalDensity[i] += density;
                    maxDensity[i] = Math.max(maxDensity[i], density);
                }
            }
        }

        double[] avgTokenSpace = new double[numberOfLevels];
        double[] avgSize = new double[numberOfLevels];
        double[] avgDensity = new double[numberOfLevels];
        double[] avgDensityMaxDensityThresholdRatio = new double[numberOfLevels];
        double[] maxDensityMaxDensityThresholdRatio = new double[numberOfLevels];
        for (int i = 0; i < numberOfLevels; i++)
        {
            avgTokenSpace[i] = average(totalTokenSpace[i], sstableCount[i]);
            avgSize[i] = average(totalOnDiskSize[i], sstableCount[i]);
            avgDensity[i] = average(totalDensity[i], sstableCount[i]);
            avgDensityMaxDensityThresholdRatio[i] = avgDensity[i] / maxDensityThreshold[i];
            maxDensityMaxDensityThresholdRatio[i] = maxDensity[i] / maxDensityThreshold[i];
        }

        return new UnifiedCompactionLevelStats(Arrays.copyOf(sstableCount, numberOfLevels),
                                               Arrays.copyOf(totalOnDiskSize, numberOfLevels),
                                               avgTokenSpace,
                                               Arrays.copyOf(maxDensityThreshold, numberOfLevels),
                                               avgSize,
                                               avgDensity,
                                               avgDensityMaxDensityThresholdRatio,
                                               maxDensityMaxDensityThresholdRatio);
    }

    private static double tokenSpaceCoverage(UnifiedCompactionStrategy strategy, SSTableReader sstable)
    {
        double reported = sstable.tokenSpaceCoverage();
        if (reported > 0) // also false for NaN
            return reported;
        return strategy.getShardManager().rangeSpanned(sstable.getFirst(), sstable.getLast());
    }

    private static double average(double total, int count)
    {
        return count == 0 ? 0 : total / count;
    }

    public CompositeData toCompositeData()
    {
        Map<String, Object> valueMap = new HashMap<>();
        valueMap.put(ITEM_NAMES[0], sstableCount);
        valueMap.put(ITEM_NAMES[1], totalOnDiskSize);
        valueMap.put(ITEM_NAMES[2], avgTokenSpace);
        valueMap.put(ITEM_NAMES[3], maxDensityThreshold);
        valueMap.put(ITEM_NAMES[4], avgSize);
        valueMap.put(ITEM_NAMES[5], avgDensity);
        valueMap.put(ITEM_NAMES[6], avgDensityMaxDensityThresholdRatio);
        valueMap.put(ITEM_NAMES[7], maxDensityMaxDensityThresholdRatio);

        try
        {
            return new CompositeDataSupport(COMPOSITE_TYPE, valueMap);
        }
        catch (final OpenDataException e)
        {
            throw new RuntimeException(e);
        }
    }

    public static UnifiedCompactionLevelStats fromCompositeData(final CompositeData data)
    {
        assert data.getCompositeType().equals(COMPOSITE_TYPE);

        final Object[] values = data.getAll(ITEM_NAMES);

        return new UnifiedCompactionLevelStats((int[]) values[0],
                                               (long[]) values[1],
                                               (double[]) values[2],
                                               (double[]) values[3],
                                               (double[]) values[4],
                                               (double[]) values[5],
                                               (double[]) values[6],
                                               (double[]) values[7]);
    }
}
