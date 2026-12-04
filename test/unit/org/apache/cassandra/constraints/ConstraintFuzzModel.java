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

package org.apache.cassandra.constraints;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.LongFunction;
import java.util.regex.Pattern;

import accord.utils.RandomSource;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;

/**
 * Model of the column constraints for the fuzz tests: value domains, the constraints that can be put on them, and an
 * oracle that says, <em>independently of the implementation under test</em>, whether a value satisfies them and
 * whether a combination of constraints is a legal definition.
 * <p>
 * The oracles are written against the documented semantics (doc/.../constraints.adoc) and plain JDK types
 * ({@link BigInteger}, {@link BigDecimal}, {@link String}, {@link Pattern}), not against the comparators or checkers in
 * {@code org.apache.cassandra.cql3.constraints}.
 */
final class ConstraintFuzzModel
{
    private ConstraintFuzzModel() {}

    // ------------------------------------------------------------------------------------------------------------
    // Operators and atoms
    // ------------------------------------------------------------------------------------------------------------

    enum Op
    {
        EQ("="), NEQ("!="), GT(">"), GTE(">="), LT("<"), LTE("<=");

        final String cql;

        Op(String cql)
        {
            this.cql = cql;
        }

        /** @param cmp result of comparing the left operand to the right one */
        boolean holds(int cmp)
        {
            switch (this)
            {
                case EQ: return cmp == 0;
                case NEQ: return cmp != 0;
                case GT: return cmp > 0;
                case GTE: return cmp >= 0;
                case LT: return cmp < 0;
                case LTE: return cmp <= 0;
                default: throw new AssertionError(this);
            }
        }

        boolean isLowerBound()
        {
            return this == GT || this == GTE;
        }

        boolean isUpperBound()
        {
            return this == LT || this == LTE;
        }

        boolean isInclusive()
        {
            return this == GTE || this == LTE;
        }
    }

    /** {@code <op> <term>}, the term being a value of the domain it is defined on. */
    static final class Atom
    {
        final Op op;
        final Object term;

        Atom(Op op, Object term)
        {
            this.op = op;
            this.term = term;
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // Value domains
    // ------------------------------------------------------------------------------------------------------------

    /**
     * A set of values a column can hold, with the Java-side ordering and rendering used by the oracle. Values are
     * plain Java objects ({@link Long}, {@link BigInteger}, {@link String}...) and are rendered to the CQL literal that
     * is used both to write them and to define constraint terms.
     */
    abstract static class Domain
    {
        final String cqlType;
        final AbstractType<?> type;
        final boolean quoted;

        Domain(String cqlType, AbstractType<?> type, boolean quoted)
        {
            this.cqlType = cqlType;
            this.type = type;
            this.quoted = quoted;
        }

        abstract Object random(RandomSource rs);

        /** The value as accepted by {@link AbstractType#fromString(String)}. */
        abstract String raw(Object v);

        abstract int compare(Object a, Object b);

        /** Smallest value strictly greater than {@code v}, or {@code v} itself when it is the maximum. */
        Object next(Object v)
        {
            return v;
        }

        /** Greatest value strictly lower than {@code v}, or {@code v} itself when it is the minimum. */
        Object prev(Object v)
        {
            return v;
        }

        Object min()
        {
            return null;
        }

        Object max()
        {
            return null;
        }

        /** Whether the type has only whole numbers, so that no value lies between 5 and 6. */
        boolean isWhole()
        {
            return false;
        }

        /** The value as a whole number, for the types where {@link #isWhole()}. */
        BigInteger wholeValue(Object v)
        {
            throw new UnsupportedOperationException(cqlType);
        }

        /** Smallest and largest value of the type, null when it has none (or when the model does not need it). */
        BigInteger typeMin()
        {
            return null;
        }

        BigInteger typeMax()
        {
            return null;
        }

        /** Values that compare equal to {@code v} but are represented differently. */
        List<Object> equivalents(Object v)
        {
            return Collections.emptyList();
        }

        boolean isNumeric()
        {
            return min() != null;
        }

        String literal(Object v)
        {
            return quoted ? quote(raw(v)) : raw(v);
        }

        String json(Object v)
        {
            return quoted ? jsonString(raw(v)) : raw(v);
        }

        ByteBuffer bytes(Object v)
        {
            return type.fromString(raw(v));
        }

        @Override
        public String toString()
        {
            return cqlType;
        }
    }

    static String quote(String raw)
    {
        return '\'' + raw.replace("'", "''") + '\'';
    }

    static String jsonString(String raw)
    {
        StringBuilder sb = new StringBuilder("\"");
        for (int i = 0; i < raw.length(); i++)
        {
            char c = raw.charAt(i);
            switch (c)
            {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default: sb.append(c);
            }
        }
        return sb.append('"').toString();
    }

    private static long clamp(long v, long min, long max)
    {
        return Math.max(min, Math.min(max, v));
    }

    /** Domains backed by a {@code long}: the integral types, timestamp, date (days) and time (nanos). */
    static final class LongDomain extends Domain
    {
        private static final DateTimeFormatter TIME = DateTimeFormatter.ofPattern("HH:mm:ss.SSSSSSSSS");

        private final long min;
        private final long max;
        private final LongFunction<String> raw;
        private BigInteger typeMin;
        private BigInteger typeMax;

        LongDomain withLimits(Long typeMin, Long typeMax)
        {
            this.typeMin = typeMin == null ? null : BigInteger.valueOf(typeMin);
            this.typeMax = typeMax == null ? null : BigInteger.valueOf(typeMax);
            return this;
        }

        @Override
        boolean isWhole()
        {
            return true;
        }

        @Override
        BigInteger wholeValue(Object v)
        {
            return BigInteger.valueOf((Long) v);
        }

        @Override
        BigInteger typeMin()
        {
            return typeMin;
        }

        @Override
        BigInteger typeMax()
        {
            return typeMax;
        }

        LongDomain(String cqlType, AbstractType<?> type, boolean quoted, long min, long max, LongFunction<String> raw)
        {
            super(cqlType, type, quoted);
            this.min = min;
            this.max = max;
            this.raw = raw;
        }

        static LongDomain integral(String cqlType, AbstractType<?> type, long min, long max)
        {
            return new LongDomain(cqlType, type, false, min, max, Long::toString).withLimits(min, max);
        }

        /** INSERT JSON refuses a timestamp written as a JSON integer that fits an int, so it is written as a string */
        @Override
        String json(Object v)
        {
            return quoted || type == TimestampType.instance ? jsonString(raw(v)) : raw(v);
        }

        @Override
        Object random(RandomSource rs)
        {
            switch (rs.nextInt(6))
            {
                case 0: return clamp(rs.nextInt(-20, 21), min, max);
                case 1: return clamp(min + rs.nextInt(0, 6), min, max);
                case 2: return clamp(max - rs.nextInt(0, 6), min, max);
                case 3: return clamp(rs.nextLong(-1000, 1000), min, max);
                default:
                    if (min == Long.MIN_VALUE && max == Long.MAX_VALUE)
                        return rs.nextLong();
                    return min + rs.nextLong(max - min + 1);
            }
        }

        @Override
        String raw(Object v)
        {
            return raw.apply((Long) v);
        }

        @Override
        int compare(Object a, Object b)
        {
            return Long.compare((Long) a, (Long) b);
        }

        @Override
        Object next(Object v)
        {
            return (Long) v == max ? v : (Long) v + 1;
        }

        @Override
        Object prev(Object v)
        {
            return (Long) v == min ? v : (Long) v - 1;
        }

        @Override
        Object min()
        {
            return min;
        }

        @Override
        Object max()
        {
            return max;
        }

        static LongDomain date()
        {
            // 1000-01-01 .. 9999-12-31
            return new LongDomain("date", SimpleDateType.instance, true, -354285, 2932896, d -> LocalDate.ofEpochDay(d).toString());
        }

        static LongDomain time()
        {
            return new LongDomain("time", TimeType.instance, true, 0, 86_399_999_999_999L, n -> LocalTime.ofNanoOfDay(n).format(TIME)).withLimits(0L, 86_399_999_999_999L);
        }

        static LongDomain timestamp()
        {
            // year 1 .. year 9999, in millis
            return new LongDomain("timestamp", TimestampType.instance, false, -62_135_596_800_000L, 253_402_300_799_999L, Long::toString);
        }
    }

    static final class VarintDomain extends Domain
    {
        private static final BigInteger BOUND = BigInteger.ONE.shiftLeft(100);

        VarintDomain()
        {
            super("varint", IntegerType.instance, false);
        }

        @Override
        Object random(RandomSource rs)
        {
            if (rs.nextInt(3) == 0)
                return BigInteger.valueOf(rs.nextInt(-20, 21));
            BigInteger v = new BigInteger(rs.nextInt(1, 101), rs.asJdkRandom());
            return rs.nextBoolean() ? v : v.negate();
        }

        @Override
        boolean isWhole()
        {
            return true;
        }

        @Override
        BigInteger wholeValue(Object v)
        {
            return (BigInteger) v;
        }

        @Override
        String raw(Object v)
        {
            return v.toString();
        }

        @Override
        int compare(Object a, Object b)
        {
            return ((BigInteger) a).compareTo((BigInteger) b);
        }

        @Override
        Object next(Object v)
        {
            return ((BigInteger) v).add(BigInteger.ONE);
        }

        @Override
        Object prev(Object v)
        {
            return ((BigInteger) v).subtract(BigInteger.ONE);
        }

        @Override
        Object min()
        {
            return BOUND.negate();
        }

        @Override
        Object max()
        {
            return BOUND;
        }
    }

    static final class DecimalDomain extends Domain
    {
        DecimalDomain()
        {
            super("decimal", DecimalType.instance, false);
        }

        /** a JSON number is read as a double by INSERT JSON, which loses precision: use a string */
        @Override
        String json(Object v)
        {
            return jsonString(raw(v));
        }

        @Override
        Object random(RandomSource rs)
        {
            int scale = rs.nextInt(0, 9);
            BigInteger unscaled = rs.nextInt(4) == 0
                                  ? BigInteger.valueOf(rs.nextInt(-50, 51))
                                  : new BigInteger(rs.nextInt(1, 61), rs.asJdkRandom());
            if (rs.nextBoolean())
                unscaled = unscaled.negate();
            return new BigDecimal(unscaled, scale);
        }

        @Override
        String raw(Object v)
        {
            return ((BigDecimal) v).toPlainString();
        }

        @Override
        int compare(Object a, Object b)
        {
            return ((BigDecimal) a).compareTo((BigDecimal) b);
        }

        private static BigDecimal ulp(BigDecimal v)
        {
            return BigDecimal.ONE.movePointLeft(Math.max(0, v.scale()));
        }

        @Override
        Object next(Object v)
        {
            return ((BigDecimal) v).add(ulp((BigDecimal) v));
        }

        @Override
        Object prev(Object v)
        {
            return ((BigDecimal) v).subtract(ulp((BigDecimal) v));
        }

        @Override
        List<Object> equivalents(Object v)
        {
            BigDecimal d = (BigDecimal) v;
            return List.of(d.setScale(Math.max(0, d.scale()) + 2));
        }

        @Override
        Object min()
        {
            return new BigDecimal(BigInteger.TEN.pow(30).negate());
        }

        @Override
        Object max()
        {
            return new BigDecimal(BigInteger.TEN.pow(30));
        }
    }

    /** double and float. Never produces NaN, infinities or negative zero. */
    static final class FloatingDomain extends Domain
    {
        private final boolean isDouble;

        FloatingDomain(boolean isDouble)
        {
            super(isDouble ? "double" : "float", isDouble ? DoubleType.instance : FloatType.instance, false);
            this.isDouble = isDouble;
        }

        /** a JSON number is read as a double by INSERT JSON; a string is parsed as the column type */
        @Override
        String json(Object v)
        {
            return jsonString(raw(v));
        }

        private Number norm(double d)
        {
            if (d == 0.0d)
                d = 0.0d; // drops the sign of negative zero
            return isDouble ? (Number) d : (Number) (float) d;
        }

        @Override
        Object random(RandomSource rs)
        {
            if (rs.nextInt(4) == 0)
                return norm(rs.nextInt(-20, 21) / 4.0d);
            double mantissa = rs.nextDouble() * (rs.nextBoolean() ? 1 : -1);
            double d = mantissa * Math.pow(10, rs.nextInt(-8, 31));
            return norm(d);
        }

        @Override
        String raw(Object v)
        {
            return v.toString();
        }

        @Override
        int compare(Object a, Object b)
        {
            return isDouble ? Double.compare((Double) a, (Double) b) : Float.compare((Float) a, (Float) b);
        }

        @Override
        Object next(Object v)
        {
            if (isDouble)
            {
                double d = Math.nextUp((Double) v);
                return Double.isInfinite(d) ? v : norm(d);
            }
            float f = Math.nextUp((Float) v);
            return Float.isInfinite(f) ? v : norm(f);
        }

        @Override
        Object prev(Object v)
        {
            if (isDouble)
            {
                double d = Math.nextDown((Double) v);
                return Double.isInfinite(d) ? v : norm(d);
            }
            float f = Math.nextDown((Float) v);
            return Float.isInfinite(f) ? v : norm(f);
        }

        @Override
        Object min()
        {
            return isDouble ? (Object) (-Double.MAX_VALUE) : (Object) (-Float.MAX_VALUE);
        }

        @Override
        Object max()
        {
            return isDouble ? (Object) Double.MAX_VALUE : (Object) Float.MAX_VALUE;
        }
    }

    /** The types scalar constraints (=, !=, <, <=, >, >=) are supported on. Counters are left out: they cannot be INSERTed. */
    static final List<Domain> SCALAR_DOMAINS = List.of(LongDomain.integral("tinyint", ByteType.instance, Byte.MIN_VALUE, Byte.MAX_VALUE),
                                                       LongDomain.integral("smallint", ShortType.instance, Short.MIN_VALUE, Short.MAX_VALUE),
                                                       LongDomain.integral("int", Int32Type.instance, Integer.MIN_VALUE, Integer.MAX_VALUE),
                                                       LongDomain.integral("bigint", LongType.instance, Long.MIN_VALUE, Long.MAX_VALUE),
                                                       new VarintDomain(),
                                                       new DecimalDomain(),
                                                       new FloatingDomain(true),
                                                       new FloatingDomain(false),
                                                       LongDomain.timestamp(),
                                                       LongDomain.date(),
                                                       LongDomain.time());

    /** Small non-negative integers, the terms of LENGTH() / OCTET_LENGTH(). */
    static final Domain LENGTH_TERMS = new LongDomain("int", Int32Type.instance, false, 0, 16, Long::toString).withLimits(0L, null); // a length is never negative

    // ------------------------------------------------------------------------------------------------------------
    // Textual domains (text, ascii, blob)
    // ------------------------------------------------------------------------------------------------------------

    enum Metric
    {
        LENGTH("LENGTH"), OCTET_LENGTH("OCTET_LENGTH");

        final String function;

        Metric(String function)
        {
            this.function = function;
        }
    }

    private static final String[] TEXT_CHARS = { "a", "b", "c", "x", "y", "z", "0", "7", " ", "\u00e9", "\u00f1", "\u20ac", "\u65e5" };
    private static final String EMOJI = "\ud83d\ude00";

    static final class TextDomain extends Domain
    {
        enum Kind { TEXT, ASCII, BLOB }

        final Kind kind;

        TextDomain(Kind kind)
        {
            super(kind.name().toLowerCase(), kind == Kind.TEXT ? UTF8Type.instance : kind == Kind.ASCII ? AsciiType.instance : BytesType.instance, kind != Kind.BLOB);
            this.kind = kind;
        }

        @Override
        Object random(RandomSource rs)
        {
            return generate(rs, Metric.OCTET_LENGTH, rs.nextInt(0, 12));
        }

        String generate(RandomSource rs, Metric metric, int target)
        {
            if (kind == Kind.BLOB)
            {
                StringBuilder sb = new StringBuilder();
                for (int i = 0; i < target; i++)
                    sb.append(String.format("%02x", rs.nextInt(256)));
                return sb.toString();
            }

            StringBuilder sb = new StringBuilder();
            int used = 0;
            while (used < target)
            {
                int remaining = target - used;
                String c;
                int cost;
                if (kind == Kind.ASCII)
                {
                    c = TEXT_CHARS[rs.nextInt(0, 9)];
                    cost = 1;
                }
                else
                {
                    c = rs.nextInt(12) == 0 ? EMOJI : TEXT_CHARS[rs.nextInt(TEXT_CHARS.length)];
                    cost = cost(c, metric);
                    if (cost > remaining)
                    {
                        c = "a";
                        cost = 1;
                    }
                }
                sb.append(c);
                used += cost;
            }
            return sb.toString();
        }

        private static int cost(String c, Metric metric)
        {
            return metric == Metric.LENGTH ? (int) c.codePoints().count() : c.getBytes(StandardCharsets.UTF_8).length;
        }

        /** The independent oracle for LENGTH() and OCTET_LENGTH(). */
        int measure(Metric metric, String raw)
        {
            switch (kind)
            {
                case BLOB: return raw.length() / 2;
                case ASCII: return raw.length();
                default: return metric == Metric.LENGTH ? (int) raw.codePoints().count() : raw.getBytes(StandardCharsets.UTF_8).length;
            }
        }

        /** For a blob, the hex digits without the 0x prefix, which is what {@link AbstractType#fromString} takes. */
        @Override
        String raw(Object v)
        {
            return (String) v;
        }

        @Override
        String literal(Object v)
        {
            return kind == Kind.BLOB ? "0x" + v : super.literal(v);
        }

        @Override
        String json(Object v)
        {
            return kind == Kind.BLOB ? '"' + "0x" + v + '"' : super.json(v);
        }

        @Override
        int compare(Object a, Object b)
        {
            return ((String) a).compareTo((String) b);
        }

        boolean isEmpty(Object v)
        {
            return ((String) v).isEmpty();
        }
    }

    static final List<TextDomain> TEXT_DOMAINS = List.of(new TextDomain(TextDomain.Kind.TEXT), new TextDomain(TextDomain.Kind.ASCII), new TextDomain(TextDomain.Kind.BLOB));
    static final List<TextDomain> STRING_DOMAINS = TEXT_DOMAINS.subList(0, 2);

    /** A domain that has a single representative value; enough for constraints that do not look at the value (NOT NULL). */
    static final class ConstantDomain extends Domain
    {
        private final String raw;
        private final String literal;
        private final String json;

        ConstantDomain(String cqlType, AbstractType<?> type, String raw, String literal, String json)
        {
            super(cqlType, type, false);
            this.raw = raw;
            this.literal = literal;
            this.json = json;
        }

        @Override
        Object random(RandomSource rs)
        {
            return raw;
        }

        @Override
        String raw(Object v)
        {
            return raw;
        }

        @Override
        String literal(Object v)
        {
            return literal;
        }

        @Override
        String json(Object v)
        {
            return json;
        }

        @Override
        int compare(Object a, Object b)
        {
            return 0;
        }
    }

    static final List<Domain> NOT_NULL_DOMAINS =
    List.of(new ConstantDomain("boolean", BooleanType.instance, "true", "true", "true"),
            new ConstantDomain("uuid", UUIDType.instance, "123e4567-e89b-12d3-a456-426614174000", "123e4567-e89b-12d3-a456-426614174000", "\"123e4567-e89b-12d3-a456-426614174000\""),
            new ConstantDomain("inet", InetAddressType.instance, "127.0.0.1", "'127.0.0.1'", "\"127.0.0.1\""),
            SCALAR_DOMAINS.get(2),
            TEXT_DOMAINS.get(0),
            TEXT_DOMAINS.get(2));

    // ------------------------------------------------------------------------------------------------------------
    // Checks: the constraints themselves, with their oracle
    // ------------------------------------------------------------------------------------------------------------

    /** One constraint on a column, with an independent oracle. */
    abstract static class Check
    {
        /** The constraint as written after CHECK. */
        abstract String cql(Domain domain, String column);

        abstract boolean holds(Domain domain, Object value);

        /** Substrings of which at least one must appear in the message when {@link #holds} is false. */
        abstract String violation(String column);

        /** Values worth trying because they sit on or next to the boundary of the constraint. */
        List<Object> boundary(RandomSource rs, Domain domain)
        {
            return Collections.emptyList();
        }

        boolean isNotNull()
        {
            return false;
        }
    }

    static final class ScalarCheck extends Check
    {
        final Atom atom;

        ScalarCheck(Atom atom)
        {
            this.atom = atom;
        }

        @Override
        String cql(Domain domain, String column)
        {
            return column + ' ' + atom.op.cql + ' ' + domain.literal(atom.term);
        }

        @Override
        boolean holds(Domain domain, Object value)
        {
            return atom.op.holds(domain.compare(value, atom.term));
        }

        @Override
        String violation(String column)
        {
            return "does not satisfy value constraint for column '" + column + "'";
        }

        @Override
        List<Object> boundary(RandomSource rs, Domain domain)
        {
            List<Object> values = new ArrayList<>(List.of(atom.term, domain.next(atom.term), domain.prev(atom.term)));
            values.addAll(domain.equivalents(atom.term));
            return values;
        }
    }

    static final class MetricCheck extends Check
    {
        final Metric metric;
        final Atom atom;

        MetricCheck(Metric metric, Atom atom)
        {
            this.metric = metric;
            this.atom = atom;
        }

        @Override
        String cql(Domain domain, String column)
        {
            return metric.function + "() " + atom.op.cql + ' ' + atom.term;
        }

        @Override
        boolean holds(Domain domain, Object value)
        {
            return atom.op.holds(Integer.compare(((TextDomain) domain).measure(metric, (String) value), (int) (long) (Long) atom.term));
        }

        @Override
        String violation(String column)
        {
            return "does not satisfy value constraint for column '" + column + "'";
        }

        @Override
        List<Object> boundary(RandomSource rs, Domain domain)
        {
            TextDomain text = (TextDomain) domain;
            List<Object> values = new ArrayList<>();
            int term = (int) (long) (Long) atom.term;
            for (int target : new int[]{ term - 1, term, term + 1 })
                if (target >= 0)
                    values.add(text.generate(rs, metric, target));
            return values;
        }
    }

    static final class RegexCase
    {
        final String regex;
        final Pattern pattern;
        private final Function<RandomSource, String> matching;

        RegexCase(String regex, Function<RandomSource, String> matching)
        {
            this.regex = regex;
            this.pattern = Pattern.compile(regex);
            this.matching = matching;
        }

        String matching(RandomSource rs)
        {
            return matching.apply(rs);
        }
    }

    private static String letters(RandomSource rs, int min, int max, char from, char to)
    {
        StringBuilder sb = new StringBuilder();
        int n = rs.nextInt(min, max + 1);
        for (int i = 0; i < n; i++)
            sb.append((char) rs.nextInt(from, to + 1));
        return sb.toString();
    }

    static final List<RegexCase> REGEXES =
    List.of(new RegexCase("a..b", rs -> "a" + letters(rs, 2, 2, 'a', 'z') + "b"),
            new RegexCase("[a-z]+", rs -> letters(rs, 1, 8, 'a', 'z')),
            new RegexCase("[0-9]{3}-[0-9]{2}", rs -> letters(rs, 3, 3, '0', '9') + '-' + letters(rs, 2, 2, '0', '9')),
            new RegexCase("(foo|bar)+", rs -> { StringBuilder sb = new StringBuilder(); for (int i = rs.nextInt(1, 4); i > 0; i--) sb.append(rs.nextBoolean() ? "foo" : "bar"); return sb.toString(); }),
            new RegexCase(".*@.*\\.com", rs -> letters(rs, 0, 5, 'a', 'z') + '@' + letters(rs, 0, 5, 'a', 'z') + ".com"),
            new RegexCase("[A-Z][a-z]*", rs -> letters(rs, 1, 1, 'A', 'Z') + letters(rs, 0, 5, 'a', 'z')),
            new RegexCase("x*", rs -> "x".repeat(rs.nextInt(0, 4))));

    static final class RegexCheck extends Check
    {
        final RegexCase regex;
        final Op op; // EQ or NEQ

        RegexCheck(RegexCase regex, Op op)
        {
            this.regex = regex;
            this.op = op;
        }

        @Override
        String cql(Domain domain, String column)
        {
            return "REGEXP() " + op.cql + ' ' + quote(regex.regex);
        }

        @Override
        boolean holds(Domain domain, Object value)
        {
            boolean matches = regex.pattern.matcher((String) value).matches();
            return op == Op.EQ ? matches : !matches;
        }

        @Override
        String violation(String column)
        {
            return "regular expression";
        }

        @Override
        List<Object> boundary(RandomSource rs, Domain domain)
        {
            String ok = regex.matching(rs);
            List<Object> values = new ArrayList<>();
            values.add(ok);
            values.add(ok + "!");
            values.add(ok + ok);
            if (!ok.isEmpty())
            {
                values.add(ok.substring(1));
                values.add(ok.substring(0, ok.length() - 1));
                values.add("#" + ok.substring(1));
            }
            return values;
        }
    }

    static final List<String> VALID_JSON = List.of("{}", "[]", "{\"a\":1}", "[1,2,3]", "\"str\"", "123", "-1.5e3", "true", "null",
                                                   "{\"a\":{\"b\":[1,{\"c\":null}]}}", " { \"a\" : 1 } ", "{\"u\":\"\\u00e9\"}",
                                                   "{} \n", "\t[1]  ");
    static final List<String> INVALID_JSON = List.of("{", "}", "[1,2", "[1,]", "{\"a\":}", "{a:1}", "{'a':1}", "abc", "tru", "{\"a\":1,}",
                                                     "[1 2]", "{\"a\" 1}", "\"unterminated", "", "1.2.3", "[}",
                                                     // a valid document followed by something else
                                                     "{\"a\":1} garbage", "[1,2] ]", "1 2", "{} {}", "null x");

    static final class JsonCheck extends Check
    {
        @Override
        String cql(Domain domain, String column)
        {
            return "JSON()";
        }

        @Override
        boolean holds(Domain domain, Object value)
        {
            return VALID_JSON.contains(value);
        }

        @Override
        String violation(String column)
        {
            return "not a valid JSON";
        }

        @Override
        List<Object> boundary(RandomSource rs, Domain domain)
        {
            List<Object> values = new ArrayList<>();
            for (int i = 0; i < 3; i++)
            {
                values.add(VALID_JSON.get(rs.nextInt(VALID_JSON.size())));
                values.add(INVALID_JSON.get(rs.nextInt(INVALID_JSON.size())));
            }
            return values;
        }
    }

    static final class NotNullCheck extends Check
    {
        final boolean inline;

        NotNullCheck(boolean inline)
        {
            this.inline = inline;
        }

        @Override
        String cql(Domain domain, String column)
        {
            return "NOT NULL";
        }

        @Override
        boolean holds(Domain domain, Object value)
        {
            return true; // any non-null value
        }

        @Override
        String violation(String column)
        {
            return "has to be specified";
        }

        @Override
        boolean isNotNull()
        {
            return true;
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // Constrained columns
    // ------------------------------------------------------------------------------------------------------------

    enum Placement
    {
        PARTITION_KEY, CLUSTERING, STATIC, REGULAR;

        boolean isKey()
        {
            return this == PARTITION_KEY || this == CLUSTERING;
        }
    }

    enum CandidateKind { VALUE, NULL, OMIT }

    /** Something to write to the constrained column, and whether the oracle says the write must succeed. */
    static final class Candidate
    {
        final CandidateKind kind;
        final Object value;
        final boolean accepted;
        /** Non-empty when {@code accepted} is false: the message must contain at least one of these. */
        final Set<String> violations;

        Candidate(CandidateKind kind, Object value, boolean accepted, Set<String> violations)
        {
            this.kind = kind;
            this.value = value;
            this.accepted = accepted;
            this.violations = violations;
        }

        @Override
        public String toString()
        {
            return kind == CandidateKind.VALUE ? "VALUE(" + value + ')' : kind.name();
        }
    }

    /** A column with its type, its constraints and everything needed to generate writes against it. */
    static final class ConstrainedColumn
    {
        final Domain domain;
        final List<Check> checks;

        ConstrainedColumn(Domain domain, List<Check> checks)
        {
            this.domain = domain;
            this.checks = checks;
        }

        boolean hasNotNull()
        {
            return checks.stream().anyMatch(Check::isNotNull);
        }

        /** What goes after {@code CHECK} in an ALTER, or null if there is nothing to check. */
        String checkClause(String column)
        {
            if (checks.isEmpty())
                return null;
            List<String> parts = new ArrayList<>();
            for (Check c : checks)
                parts.add(c.cql(domain, column));
            return String.join(" AND ", parts);
        }

        /** The column definition as used in CREATE TABLE. A NOT NULL may be written inline, as in {@code v int NOT NULL}. */
        String definition(String column, boolean staticColumn)
        {
            boolean inlineNotNull = false;
            List<String> parts = new ArrayList<>();
            for (Check c : checks)
            {
                if (c instanceof NotNullCheck && ((NotNullCheck) c).inline)
                    inlineNotNull = true;
                else
                    parts.add(c.cql(domain, column));
            }
            return column + ' ' + domain.cqlType + (staticColumn ? " static" : "") + (inlineNotNull ? " NOT NULL" : "")
                   + (parts.isEmpty() ? "" : " CHECK " + String.join(" AND ", parts));
        }

        /** Whether the oracle accepts {@code value}. */
        Candidate judge(String column, Object value)
        {
            Set<String> violations = new LinkedHashSet<>();
            for (Check c : checks)
                if (!c.holds(domain, value))
                    violations.add(c.violation(column));
            return new Candidate(CandidateKind.VALUE, value, violations.isEmpty(), violations);
        }

        /**
         * Candidates for at least {@code count} writes: every value on or around the boundaries of each constraint, random
         * values to make up the count, and for non-key columns an explicit null and an omitted column.
         */
        List<Candidate> candidates(RandomSource rs, String column, Placement placement, int count)
        {
            List<Object> values = new ArrayList<>();
            for (Check c : checks)
                values.addAll(c.boundary(rs, domain));
            if (domain.isNumeric())
            {
                values.add(domain.min());
                values.add(domain.max());
            }
            // as a consequence a JSON() column does not probe the boundary of its other constraints, only what the pools happen to hit
            if (checks.stream().anyMatch(c -> c instanceof JsonCheck))
                values.removeIf(v -> !VALID_JSON.contains(v) && !INVALID_JSON.contains(v)); // see randomValue
            while (values.size() < count)
                values.add(randomValue(rs));
            Collections.shuffle(values, rs.asJdkRandom());

            List<Candidate> candidates = new ArrayList<>();
            Set<String> seen = new HashSet<>();
            for (Object v : values)
            {
                if (!seen.add(domain.raw(v)))
                    continue;
                if (placement.isKey() && domain instanceof TextDomain && ((TextDomain) domain).isEmpty(v))
                    continue; // an empty value is not a valid key, whatever the constraint says
                candidates.add(judge(column, v));
            }

            if (!placement.isKey())
            {
                // writing null (explicitly) is always refused on a constrained column; leaving it out is only refused by NOT NULL
                boolean unconstrained = checks.isEmpty();
                candidates.add(rs.nextInt(candidates.size() + 1), new Candidate(CandidateKind.NULL, null, unconstrained, unconstrained ? Collections.emptySet() : Set.of("as it is null")));
                boolean notNull = hasNotNull();
                candidates.add(rs.nextInt(candidates.size() + 1), new Candidate(CandidateKind.OMIT, null, !notNull, notNull ? Set.of("has to be specified") : Collections.emptySet()));
            }
            return candidates;
        }

        /** A random value, avoiding what is recorded as a known issue for the constraints of this column. */
        Object randomValue(RandomSource rs)
        {
            if (checks.stream().anyMatch(c -> c instanceof JsonCheck))
            {
                // the oracle cannot tell whether a random string is JSON ("7" is): stay with known documents
                List<String> pool = rs.nextBoolean() ? VALID_JSON : INVALID_JSON;
                return pool.get(rs.nextInt(pool.size()));
            }
            if (domain instanceof TextDomain)
            {
                return ((TextDomain) domain).generate(rs, Metric.OCTET_LENGTH, rs.nextInt(0, 12));
            }
            return domain.random(rs);
        }

        /** Any value the oracle accepts, or null if none was found in a few attempts. */
        Object anyValid(RandomSource rs, String column)
        {
            for (Check c : checks)
                for (Object v : c.boundary(rs, domain))
                    if (judge(column, v).accepted)
                        return v;
            for (int i = 0; i < 50; i++)
            {
                Object v = randomValue(rs);
                if (judge(column, v).accepted)
                    return v;
            }
            return null;
        }

        @Override
        public String toString()
        {
            return definition("c", false);
        }
    }

    // ------------------------------------------------------------------------------------------------------------
    // Generators of constraint combinations
    // ------------------------------------------------------------------------------------------------------------

    private static Object term(RandomSource rs, Domain domain)
    {
        // keep terms off the extremes most of the time, so that the neighbours exist and are inside the type's range
        Object t = domain.random(rs);
        if (!domain.isNumeric())
            return t;
        if (domain.compare(t, domain.min()) == 0)
            return domain.next(t);
        if (domain.compare(t, domain.max()) == 0)
            return domain.prev(t);
        return t;
    }

    private static Op pick(RandomSource rs, Op... ops)
    {
        return ops[rs.nextInt(ops.length)];
    }

    /**
     * A combination of 1 to 3 constraints that is a legal definition: it is satisfiable, has no repeated operator,
     * does not mix equality with other operators, and does not rely on any of the behaviours recorded as known issues.
     */
    static List<Atom> legalAtoms(RandomSource rs, Domain domain)
    {
        // over whole numbers an interval such as > 5 AND < 6 holds no value: keep what the verdict accepts
        for (int attempt = 0; attempt < 50; attempt++)
        {
            List<Atom> atoms = legalAtomsOnce(rs, domain);
            if (verdict(atoms, domain).actual)
                return atoms;
        }
        return List.of(new Atom(Op.GTE, term(rs, domain)));
    }

    private static List<Atom> legalAtomsOnce(RandomSource rs, Domain domain)
    {
        Object a = term(rs, domain);
        Object b = term(rs, domain);
        if (domain.compare(a, b) > 0)
        {
            Object tmp = a;
            a = b;
            b = tmp;
        }
        if (domain.compare(a, b) == 0)
            b = domain.next(a);
        boolean haveInterval = domain.compare(a, b) < 0;

        switch (rs.nextInt(haveInterval ? 5 : 2))
        {
            case 0:
                return List.of(new Atom(Op.values()[rs.nextInt(Op.values().length)], a));
            case 1:
                return List.of(new Atom(pick(rs, Op.GT, Op.GTE, Op.LT, Op.LTE), a));
            case 2: // an interval
                return List.of(new Atom(pick(rs, Op.GT, Op.GTE), a), new Atom(pick(rs, Op.LT, Op.LTE), b));
            case 3: // a bound and a != inside of it
            {
                Op op = pick(rs, Op.GT, Op.GTE, Op.LT, Op.LTE);
                Object neq = op.isLowerBound() ? b : a;
                return List.of(new Atom(op, op.isLowerBound() ? a : b), new Atom(Op.NEQ, neq));
            }
            default: // two !=
                return List.of(new Atom(Op.NEQ, a), new Atom(Op.NEQ, b));
        }
    }

    /** A random constrained column, all of whose constraints are legal and none of which triggers a known issue. */
    static ConstrainedColumn randomLegalColumn(RandomSource rs, Placement placement)
    {
        ConstrainedColumn base = randomSingleFamilyColumn(rs, placement);
        if (base.checks.isEmpty() || base.domain instanceof ConstantDomain || rs.nextInt(4) != 0)
            return base;

        // several families on one column: the oracle is the conjunction, and the order in which they are evaluated must not matter
        List<Check> checks = new ArrayList<>(base.checks);
        boolean hasMetric = checks.stream().anyMatch(c -> c instanceof MetricCheck);
        boolean hasRegex = checks.stream().anyMatch(c -> c instanceof RegexCheck);
        boolean hasJson = checks.stream().anyMatch(c -> c instanceof JsonCheck);
        boolean text = base.domain instanceof TextDomain;
        if (text && !hasMetric)
        {
            Metric metric = rs.nextBoolean() ? Metric.LENGTH : Metric.OCTET_LENGTH;
            checks.addAll(metricChecks(metric, List.of(new Atom(rs.nextBoolean() ? Op.LTE : Op.GTE, (long) rs.nextInt(1, 12)))));
        }
        else if (text && !hasRegex && !hasJson && ((TextDomain) base.domain).kind != TextDomain.Kind.BLOB)
        {
            checks.add(rs.nextBoolean() ? new JsonCheck() : new RegexCheck(REGEXES.get(rs.nextInt(REGEXES.size())), Op.EQ));
        }
        if (!placement.isKey() && rs.nextBoolean() && checks.stream().noneMatch(Check::isNotNull))
            checks.add(new NotNullCheck(rs.nextBoolean()));
        return new ConstrainedColumn(base.domain, checks);
    }

    private static ConstrainedColumn randomSingleFamilyColumn(RandomSource rs, Placement placement)
    {
        int kind = rs.nextInt(placement.isKey() ? 10 : 12);
        if (kind < 4)
        {
            Domain domain = SCALAR_DOMAINS.get(rs.nextInt(SCALAR_DOMAINS.size()));
            return scalarColumn(domain, legalAtoms(rs, domain));
        }
        if (kind < 7)
            return metricColumn(rs, TEXT_DOMAINS.get(rs.nextInt(TEXT_DOMAINS.size())));
        if (kind < 8)
            return regexColumn(rs, STRING_DOMAINS.get(rs.nextInt(STRING_DOMAINS.size())));
        if (kind < 9)
            return jsonColumn(STRING_DOMAINS.get(rs.nextInt(STRING_DOMAINS.size())));
        if (kind < 10)
            return scalarColumn(SCALAR_DOMAINS.get(rs.nextInt(SCALAR_DOMAINS.size())), List.of()); // a plain column, no constraint
        return notNullColumn(rs);
    }

    static ConstrainedColumn scalarColumn(Domain domain, List<Atom> atoms)
    {
        List<Check> checks = new ArrayList<>();
        for (Atom atom : atoms)
            checks.add(new ScalarCheck(atom));
        return new ConstrainedColumn(domain, checks);
    }

    static ConstrainedColumn metricColumn(RandomSource rs, TextDomain domain)
    {
        // OCTET_LENGTH() and LENGTH() are different functions, so a column can have one set of each
        List<Check> checks = new ArrayList<>();
        Metric metric = rs.nextBoolean() ? Metric.LENGTH : Metric.OCTET_LENGTH;
        for (Atom atom : legalAtoms(rs, LENGTH_TERMS))
            checks.add(new MetricCheck(metric, atom));
        return new ConstrainedColumn(domain, checks);
    }

    static ConstrainedColumn regexColumn(RandomSource rs, TextDomain domain)
    {
        RegexCase regex = REGEXES.get(rs.nextInt(REGEXES.size()));
        return new ConstrainedColumn(domain, List.of(new RegexCheck(regex, rs.nextInt(4) == 0 ? Op.NEQ : Op.EQ)));
    }

    static ConstrainedColumn jsonColumn(TextDomain domain)
    {
        return new ConstrainedColumn(domain, List.of(new JsonCheck()));
    }

    static ConstrainedColumn notNullColumn(RandomSource rs)
    {
        return new ConstrainedColumn(NOT_NULL_DOMAINS.get(rs.nextInt(NOT_NULL_DOMAINS.size())), List.of(new NotNullCheck(rs.nextBoolean())));
    }

    /**
     * A new set of legal constraints for the same type as {@code column}, for ALTER. Returns checks only; the type
     * must not change.
     */
    static ConstrainedColumn alteredColumn(RandomSource rs, ConstrainedColumn column, Placement placement)
    {
        Domain domain = column.domain;
        if (domain instanceof TextDomain)
        {
            TextDomain text = (TextDomain) domain;
            int options = text.kind == TextDomain.Kind.BLOB ? 1 : 3;
            switch (rs.nextInt(options))
            {
                case 0: return metricColumn(rs, text);
                case 1: return regexColumn(rs, text);
                default: return jsonColumn(text);
            }
        }
        if (domain instanceof ConstantDomain || !placement.isKey() && rs.nextInt(5) == 0)
            return notNullColumn(rs, domain);
        return scalarColumn(domain, legalAtoms(rs, domain));
    }

    private static ConstrainedColumn notNullColumn(RandomSource rs, Domain domain)
    {
        return new ConstrainedColumn(domain, List.of(new NotNullCheck(rs.nextBoolean())));
    }

    // ------------------------------------------------------------------------------------------------------------
    // Verdict on a combination of constraints of one family (the satisfiability checks)
    // ------------------------------------------------------------------------------------------------------------

    /** What the documentation says should happen, and what the implementation does. */
    static final class Verdict
    {
        /** the combination should be accepted */
        final boolean spec;
        /** the combination is accepted today */
        final boolean actual;
        final String reason;
        /** when the implementation refuses the combination, a substring of the message */
        final String fragment;

        Verdict(boolean spec, boolean actual, String reason, String fragment)
        {
            this.spec = spec;
            this.actual = actual;
            this.reason = reason;
            this.fragment = fragment;
        }

        static Verdict accept()
        {
            return new Verdict(true, true, "legal", null);
        }

        static Verdict reject(String reason, String fragment)
        {
            return new Verdict(false, false, reason, fragment);
        }
    }

    /**
     * Classifies a list of constraints on the same column and of the same family (scalar, or one function) as the
     * documentation does: repeating an operator is a duplicate, more than 2 bounds is too many, '=' and the pairs
     * {@code >}/{@code >=}, {@code <}/{@code <=} are not supported together, and what remains must be satisfiable. The
     * ordering of the terms is judged on the real line, so {@code i > 5 AND i < 6} is satisfiable even for an int.
     */
    static Verdict verdict(List<Atom> atoms, Domain termDomain)
    {
        Map<Op, Integer> counts = new EnumMap<>(Op.class);
        for (Atom a : atoms)
            counts.merge(a.op, 1, Integer::sum);

        for (Map.Entry<Op, Integer> e : counts.entrySet())
            if (e.getKey() != Op.NEQ && e.getValue() > 1)
                return Verdict.reject("duplicate operator " + e.getKey(), "duplicate constraint definitions|can not be more than 2");

        List<Atom> neqs = new ArrayList<>();
        List<Atom> bounds = new ArrayList<>();
        for (Atom a : atoms)
            (a.op == Op.NEQ ? neqs : bounds).add(a);

        if (bounds.size() > 2)
            return Verdict.reject("more than 2 constraints", "duplicate constraint definitions|can not be more than 2");

        Set<String> neqTerms = new HashSet<>();
        for (Atom a : neqs)
            if (!neqTerms.add(termDomain.raw(a.term)))
                return Verdict.reject("duplicate != term", "duplicate constraint definitions|can not be more than 2");

        if (atoms.size() == 1 || neqs.size() == atoms.size())
            return satisfiable(bounds, neqs, termDomain) ? Verdict.accept() : Verdict.reject("not satisfiable", "not satisfiable");

        boolean specOk = true;
        String reason = "legal";
        if (atoms.size() >= 2 && counts.containsKey(Op.EQ))
        {
            specOk = false;
            reason = "= with other constraints";
        }
        else if (counts.containsKey(Op.GT) && counts.containsKey(Op.GTE) || counts.containsKey(Op.LT) && counts.containsKey(Op.LTE))
        {
            specOk = false;
            reason = ">/>= or </<= together";
        }
        else if (!satisfiable(bounds, neqs, termDomain))
        {
            specOk = false;
            reason = "not satisfiable";
        }

        if (atoms.size() == 2)
        {
            return specOk ? Verdict.accept() : Verdict.reject(reason, reason.equals("not satisfiable") ? "not satisfiable" : "not supported");
        }

        return specOk ? Verdict.accept() : Verdict.reject(reason, reason.equals("not satisfiable") ? "not satisfiable" : "not supported");
    }

    /** Whether some value of the domain satisfies all of them. */
    private static boolean satisfiable(List<Atom> bounds, List<Atom> neqs, Domain d)
    {
        if (d.isWhole())
            return satisfiableWhole(bounds, neqs, d);
        return satisfiableReal(bounds, neqs, d);
    }

    /** Over whole numbers, within the limits of the type: count the values that are left. */
    private static boolean satisfiableWhole(List<Atom> bounds, List<Atom> neqs, Domain d)
    {
        BigInteger lo = d.typeMin();
        BigInteger hi = d.typeMax();
        for (Atom a : bounds)
        {
            BigInteger v = d.wholeValue(a.term);
            switch (a.op)
            {
                case GT: lo = max(lo, v.add(BigInteger.ONE)); break;
                case GTE: lo = max(lo, v); break;
                case LT: hi = min(hi, v.subtract(BigInteger.ONE)); break;
                case LTE: hi = min(hi, v); break;
                case EQ: lo = max(lo, v); hi = min(hi, v); break;
                default: throw new AssertionError(a.op);
            }
        }
        if (lo == null || hi == null)
            return true; // unbounded on one side: infinitely many values
        BigInteger count = hi.subtract(lo).add(BigInteger.ONE);
        if (count.signum() <= 0)
            return false;
        Set<BigInteger> removed = new HashSet<>();
        for (Atom n : neqs)
        {
            BigInteger v = d.wholeValue(n.term);
            if (v.compareTo(lo) >= 0 && v.compareTo(hi) <= 0)
                removed.add(v);
        }
        return count.compareTo(BigInteger.valueOf(removed.size())) > 0;
    }

    private static BigInteger max(BigInteger a, BigInteger b)
    {
        return a == null ? b : a.max(b);
    }

    private static BigInteger min(BigInteger a, BigInteger b)
    {
        return a == null ? b : a.min(b);
    }

    private static boolean satisfiableReal(List<Atom> bounds, List<Atom> neqs, Domain d)
    {
        Atom lower = null;
        Atom upper = null;
        for (Atom a : bounds)
        {
            if (a.op.isLowerBound())
                lower = a;
            else if (a.op.isUpperBound())
                upper = a;
        }
        if (lower == null || upper == null)
            return true;
        int cmp = d.compare(lower.term, upper.term);
        if (cmp < 0)
            return true;
        if (cmp > 0 || !lower.op.isInclusive() || !upper.op.isInclusive())
            return false;
        // a single point: removed by a != on it
        for (Atom n : neqs)
            if (d.compare(n.term, lower.term) == 0)
                return false;
        return true;
    }

    /** Random atoms for the definition-time property: repeated operators, equal and unordered terms are all possible. */
    static List<Atom> arbitraryAtoms(RandomSource rs, Domain domain, int count)
    {
        // a small pool of terms, so that the same term is frequently used twice
        Object[] pool = new Object[3];
        pool[0] = term(rs, domain);
        pool[1] = domain.next(pool[0]);
        pool[2] = domain.next(pool[1]);
        List<Atom> atoms = new ArrayList<>();
        for (int i = 0; i < count; i++)
            atoms.add(new Atom(Op.values()[rs.nextInt(Op.values().length)], pool[rs.nextInt(pool.length)]));
        return atoms;
    }

    static List<Check> scalarChecks(List<Atom> atoms)
    {
        List<Check> checks = new ArrayList<>();
        for (Atom a : atoms)
            checks.add(new ScalarCheck(a));
        return checks;
    }

    static List<Check> metricChecks(Metric metric, List<Atom> atoms)
    {
        List<Check> checks = new ArrayList<>();
        for (Atom a : atoms)
            checks.add(new MetricCheck(metric, a));
        return checks;
    }

    static <T> List<T> concat(List<T> a, List<T> b)
    {
        List<T> all = new ArrayList<>(a);
        all.addAll(b);
        return all;
    }

    static String describe(List<Atom> atoms, Domain termDomain)
    {
        return Arrays.toString(atoms.stream().map(a -> a.op.cql + ' ' + termDomain.raw(a.term)).toArray());
    }
}
