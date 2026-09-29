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

package org.apache.cassandra.db.compaction.unified;

import java.util.List;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.exceptions.ConfigurationException;

import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TimeBucketTest
{
    private static final long DAY = TimeUnit.DAYS.toMicros(1);

    @Test
    public void testParse()
    {
        assertTrue(TimeBucket.parse("T4, L10").isEmpty());

        List<TimeBucket> buckets = TimeBucket.parse("T6, T2 until 1d; L5 UNTIL 1d12h ;L10");
        assertEquals(3, buckets.size());
        assertBucket(buckets.get(0), TimeBucket.Mode.UNTIL, DAY, 4, 0);
        assertBucket(buckets.get(1), TimeBucket.Mode.UNTIL, DAY + DAY / 2, -3);
        assertBucket(buckets.get(2), TimeBucket.Mode.REST, 0, -8);

        buckets = TimeBucket.parse("T4 until 1m; L1000000 every 2w");
        assertEquals(2, buckets.size());
        assertBucket(buckets.get(0), TimeBucket.Mode.UNTIL, TimeUnit.MINUTES.toMicros(1), 2);
        assertBucket(buckets.get(1), TimeBucket.Mode.EVERY, 14 * DAY, -999998);

        buckets = TimeBucket.parse("T4 every 1d");
        assertEquals(1, buckets.size());
        assertBucket(buckets.get(0), TimeBucket.Mode.EVERY, DAY, 2);
    }

    private static void assertBucket(TimeBucket bucket, TimeBucket.Mode mode, long durationMicros, int... scalingParameters)
    {
        assertEquals(mode, bucket.mode);
        assertEquals(durationMicros, bucket.durationMicros);
        for (int i = 0; i < scalingParameters.length; ++i)
            assertEquals(scalingParameters[i], bucket.getScalingParameter(i));
        // Higher indexes use the last value.
        assertEquals(scalingParameters[scalingParameters.length - 1], bucket.getScalingParameter(scalingParameters.length + 5));
    }

    @Test
    public void testParseErrors()
    {
        String structure = "All segments of scaling parameters";
        assertInvalid("T4 until 1d", structure);
        assertInvalid("T4 every 1d; T2", structure);
        assertInvalid("T4; T2", structure);
        assertInvalid("T4 until 2d; T2 until 1d; L10", "strictly increasing");
        assertInvalid("T4 until 1d; T2 until 1d; L10", "strictly increasing");

        assertInvalid("T4 until 1d;; L10", "Scaling parameter");
        assertInvalid("T4 until 1d;", "Scaling parameter");
        assertInvalid("; T4", "Scaling parameter");
        assertInvalid("Q4 until 1d; L10", "Scaling parameter");
        assertInvalid("T4 until 1d; L10 every", "Scaling parameter");
        assertInvalid("until 1d; L10", "Scaling parameter");
        assertInvalid("T4 until 1d; ,", "No scaling parameters");

        assertInvalid("T4 until soon; L10", "Invalid duration");
        assertInvalid("T4 until 1d x; L10", "Invalid duration");
        assertInvalid("T4 until 1d every 1d; L10", "Invalid duration");
        assertInvalid("T4 every " + Integer.MAX_VALUE + "d", "Invalid duration");
        assertInvalid("T4 every 1y", "must not use months or years");
        assertInvalid("T4 every 2mo", "must not use months or years");
        assertInvalid("T4 every -1d", "must be at least 1m");
        assertInvalid("T4 every 59s999ms", "must be at least 1m");
    }

    private static void assertInvalid(String str, String message)
    {
        assertThatExceptionOfType(ConfigurationException.class)
        .describedAs(str)
        .isThrownBy(() -> TimeBucket.parse(str))
        .withMessageContaining(message);
    }

    @Test
    public void testWindowIndex()
    {
        TimeBucket every = TimeBucket.parse("T4 every 1d").get(0);
        assertEquals(0, every.windowIndex(DAY - 1));
        assertEquals(1, every.windowIndex(DAY));
        // Windows are also aligned down before the epoch.
        assertEquals(-1, every.windowIndex(-1));
        assertEquals(-1, every.windowIndex(-DAY));
        assertEquals(-2, every.windowIndex(-DAY - 1));
    }
}
