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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.google.common.collect.Iterables;

import org.apache.cassandra.cql3.Duration;
import org.apache.cassandra.exceptions.ConfigurationException;

import static org.apache.cassandra.utils.LocalizeString.toUpperCaseLocalized;

/**
 * One of the {@code ;}-separated segments of a {@code scaling_parameters} option that uses time-driven levels, e.g.
 * {@code T4 until 1d; L1000000 every 1d}. See UnifiedCompactionStrategy.md for a description.
 */
public final class TimeBucket
{
    public enum Mode
    {
        /** SSTables younger than the duration. */
        UNTIL,
        /** All older sstables, split into epoch-aligned windows of the duration. */
        EVERY,
        /** All older sstables together. Has no duration. */
        REST
    }

    private static final Pattern TIMED_SEGMENT = Pattern.compile("(.+?)\\s+(until|every)\\s+(.+)", Pattern.CASE_INSENSITIVE | Pattern.DOTALL);

    public final Mode mode;
    public final long durationMicros;
    final int[] scalingParameters;
    private final String definition;

    private TimeBucket(String definition)
    {
        Matcher matcher = TIMED_SEGMENT.matcher(definition);
        boolean timed = matcher.matches();
        this.definition = definition;
        this.mode = timed ? Mode.valueOf(toUpperCaseLocalized(matcher.group(2))) : Mode.REST;
        this.durationMicros = timed ? parseDurationMicros(matcher.group(3)) : 0;
        this.scalingParameters = Controller.parseScalingParameters(timed ? matcher.group(1) : definition);
        if (scalingParameters.length == 0) // e.g. ","
            throw new ConfigurationException("No scaling parameters in '" + definition + '\'');
    }

    /**
     * @return the time buckets from the youngest to the oldest, or an empty list if the scaling parameters do not use
     *         time-driven levels, in which case they are not validated
     */
    public static List<TimeBucket> parse(String str)
    {
        String[] segments = str.split(";", -1); // keeps empty segments, so that e.g. "T4;" is rejected
        if (segments.length == 1 && !TIMED_SEGMENT.matcher(str.trim()).matches())
            return List.of();

        List<TimeBucket> buckets = new ArrayList<>(segments.length);
        for (String segment : segments)
        {
            TimeBucket bucket = new TimeBucket(segment.trim());
            boolean isLast = buckets.size() == segments.length - 1;
            if ((bucket.mode == Mode.UNTIL) == isLast)
                throw new ConfigurationException("All segments of scaling parameters '" + str + "' except the last must have an 'until' duration, and the last must not");
            if (bucket.mode == Mode.UNTIL && !buckets.isEmpty() && bucket.durationMicros <= Iterables.getLast(buckets).durationMicros)
                throw new ConfigurationException("The 'until' durations in scaling parameters '" + str + "' must be strictly increasing");
            buckets.add(bucket);
        }
        return buckets;
    }

    private static long parseDurationMicros(String str)
    {
        Duration duration;
        long micros;
        try
        {
            duration = Duration.from(str);
            micros = Math.addExact(Math.multiplyExact(duration.getDays(), TimeUnit.DAYS.toMicros(1)), duration.getNanoseconds() / 1000);
        }
        catch (RuntimeException e) // not a duration, or too large
        {
            throw new ConfigurationException("Invalid duration '" + str + "': " + e.getMessage(), e);
        }
        if (duration.getMonths() != 0 || micros < TimeUnit.MINUTES.toMicros(1))
            throw new ConfigurationException("Duration '" + str + "' must be at least 1m and must not use months or years");
        return micros;
    }

    /**
     * @return the scaling parameter W for the given level index; higher indexes use the last value
     */
    public int getScalingParameter(int index)
    {
        return scalingParameters[Math.min(index, scalingParameters.length - 1)];
    }

    /**
     * @return the index of the {@link Mode#EVERY} window that contains the timestamp, 0 for the other modes
     */
    public long windowIndex(long timestampMicros)
    {
        return mode == Mode.EVERY ? Math.floorDiv(timestampMicros, durationMicros) : 0;
    }

    @Override
    public String toString()
    {
        return definition;
    }
}
