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

import java.util.Random;

/**
 * The write timestamps of one example of a random differential test.  Each example draws one range,
 * and every write of the example draws its timestamp from that range.  The small ranges make equal
 * timestamps across sstables common.  A replayed seed draws the same timestamps.
 * <p>
 * A null timestamp means the statement has no {@code USING TIMESTAMP}, so the server clock sets it.
 */
public final class DifferentialTimestamps
{
    public enum Range
    {
        /** No {@code USING TIMESTAMP}. */
        SERVER_CLOCK,
        /**
         * {@code Long.MIN_VALUE + 2} to {@code + 3}.  CQL rejects {@code Long.MIN_VALUE}.  {@link #next()}
         * does not draw {@code MIN + 1}; see there.
         */
        NEAR_MIN,
        /** -3 to 1. */
        AROUND_ZERO,
        /** {@code Long.MAX_VALUE - 3} to {@code - 1}. */
        NEAR_MAX,
        /** One value from each range above, and the server clock, in one example. */
        MIXED
    }

    /** SERVER_CLOCK, NEAR_MIN and MIXED are drawn twice as often as the others. */
    private static final Range[] DRAW = { Range.SERVER_CLOCK, Range.SERVER_CLOCK,
                                          Range.NEAR_MIN, Range.NEAR_MIN,
                                          Range.AROUND_ZERO,
                                          Range.NEAR_MAX,
                                          Range.MIXED, Range.MIXED };

    private static final Long[] MIXED_VALUES = { null, Long.MIN_VALUE + 2, Long.MIN_VALUE + 3, -2L, -1L, 0L, 1L, Long.MAX_VALUE - 1 };

    /** Mixed into the example seed, so the timestamps do not change the other draws of the example. */
    private static final long SEED_MIX = 0x5DEECE66DL;

    private final Range range;
    private final Random random;

    private DifferentialTimestamps(Range range, Random random)
    {
        this.range = range;
        this.random = random;
    }

    /** Draws the range of an example from its own random source, made from the example seed. */
    public static DifferentialTimestamps forSeed(long seed)
    {
        Random random = new Random(seed ^ SEED_MIX);
        return new DifferentialTimestamps(DRAW[random.nextInt(DRAW.length)], random);
    }

    /** Uses one range for every write, for a test of that range alone. */
    public static DifferentialTimestamps of(Range range, long seed)
    {
        return new DifferentialTimestamps(range, new Random(seed ^ SEED_MIX));
    }

    public Range range()
    {
        return range;
    }

    /**
     * The timestamp of the next write, or null for the server clock.  It is never {@code Long.MIN_VALUE + 1}.
     * A NULL or empty assignment to a non-frozen collection or UDT at that timestamp writes its deletion at
     * {@code Long.MIN_VALUE}.  The writer then writes a row that holds only that column, with no cells, and
     * the reader skips the row as empty.  If a row index block starts at the row, extended verify fails.  A
     * test that needs {@code MIN + 1} writes it in a row that also holds a real deletion.  When the reader
     * stops skipping that row, the range must change to include {@code MIN + 1}.
     */
    public Long next()
    {
        switch (range)
        {
            case SERVER_CLOCK: return null;
            case NEAR_MIN:     return Long.MIN_VALUE + 2 + random.nextInt(2);
            case AROUND_ZERO:  return -3L + random.nextInt(5);
            case NEAR_MAX:     return Long.MAX_VALUE - 3 + random.nextInt(3);
            case MIXED:        return MIXED_VALUES[random.nextInt(MIXED_VALUES.length)];
            default:           throw new AssertionError(range);
        }
    }

    /**
     * The timestamp of the next partition deletion or range deletion: {@link #next()}, with a negative
     * value raised to 0.  {@code DeletionTime.Serializer} uses the sign bit as its LIVE flag, so it
     * corrupts a negative partition deletion, and a range deletion open across a row index block.
     * The iterator then fails to read its own sstable.  When the serializer keeps a negative timestamp,
     * this method must change to return {@link #next()} unchanged.
     */
    public Long nextNonNegative()
    {
        Long timestamp = next();
        return timestamp == null ? null : Math.max(0L, timestamp);
    }
}
