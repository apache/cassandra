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

package org.apache.cassandra.cql3.constraints;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.Date;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.StringJoiner;
import java.util.TreeSet;
import java.util.concurrent.TimeUnit;

import com.google.common.collect.BoundType;
import com.google.common.collect.Range;
import com.google.common.collect.RangeSet;
import com.google.common.collect.TreeRangeSet;

import org.apache.cassandra.cql3.functions.types.ParseUtils;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.utils.Pair;

import static java.lang.String.format;
import static org.apache.cassandra.cql3.Operator.NEQ;
import static org.apache.cassandra.cql3.constraints.ColumnConstraint.ConstraintType.FUNCTION;

public abstract class AbstractFunctionSatisfiabilityChecker<CONSTRAINT_TYPE extends AbstractFunctionConstraint<CONSTRAINT_TYPE>>
{
    /**
     * Performs check if constraints are satisfiable or not.
     *
     * @param functionName   name of function
     * @param constraints    list of constraints to set
     * @param columnMetadata metadata of a column.
     */
    public void check(String functionName, List<ColumnConstraint<?>> constraints, ColumnMetadata columnMetadata)
    {
        Pair<List<CONSTRAINT_TYPE>, List<CONSTRAINT_TYPE>> filteredConstraints = categorizeConstraints(constraints, functionName);

        if (filteredConstraints.left.isEmpty())
            return;

        checkNumberOfConstraints(columnMetadata, filteredConstraints);
        checkSupportedOperators(filteredConstraints.left, functionName);
        ensureSatisfiability(columnMetadata, functionName, filteredConstraints.left);
    }

    /**
     * Categorizes given constraints into two lists. The first list, the left one in Pair, contains all
     * constraints of implementation-specific {@link org.apache.cassandra.cql3.constraints.ColumnConstraint.ConstraintType}.
     * The second list, the right one in Pair, contains all constraints of such constraint type which do have "not equal" operator.
     *
     * @param constraints  constraints to categorize
     * @param functionName name of function
     * @return pair of categorized constraints
     */
    abstract Pair<List<CONSTRAINT_TYPE>, List<CONSTRAINT_TYPE>> categorizeConstraints(List<ColumnConstraint<?>> constraints, String functionName);

    abstract AbstractType<?> returnType(ColumnMetadata columnMetadata);

    /**
     * @param returnType  type of the constrained values
     * @param constraints constraints to check, never empty
     * @return every value the constraints can be evaluated on, before any of them is applied
     */
    Range<Value> possibleValues(AbstractType<?> returnType, List<CONSTRAINT_TYPE> constraints)
    {
        return valuesOf(returnType);
    }

    private void checkSupportedOperators(List<CONSTRAINT_TYPE> allConstraints, String functionName)
    {
        for (CONSTRAINT_TYPE constraint : allConstraints)
        {
            if (!constraint.getSupportedOperators().contains(constraint.relationType()))
                throw new InvalidConstraintDefinitionException(format("%s constraint of relation '%s' is not supported. Only these are: %s",
                                                                      functionName,
                                                                      constraint.relationType(),
                                                                      constraint.getSupportedOperators()));
        }
    }

    /**
     * Checks if there are no duplicate constraints having same operator.
     *
     * @param columnMetadata      medata of a column
     * @param filteredConstraints pair of all constraints and all constraints having not-equal operator
     */
    private void checkNumberOfConstraints(ColumnMetadata columnMetadata, Pair<List<CONSTRAINT_TYPE>, List<CONSTRAINT_TYPE>> filteredConstraints)
    {
        List<? extends AbstractFunctionConstraint<CONSTRAINT_TYPE>> allConstraints = filteredConstraints.left;
        List<? extends AbstractFunctionConstraint<CONSTRAINT_TYPE>> notEqualConstraints = filteredConstraints.right;

        if ((allConstraints.size() - notEqualConstraints.size() > 2))
        {
            throw new InvalidConstraintDefinitionException(format("There can not be more than 2 constraints (not including non-equal relations) on a column '%s' but you have specified %s",
                                                                  columnMetadata.name,
                                                                  allConstraints.size()));
        }

        if (notEqualConstraints.size() > 1)
        {
            Set<String> uniqueTerms = new TreeSet<>();
            for (AbstractFunctionConstraint<CONSTRAINT_TYPE> notEqual : notEqualConstraints)
            {
                if (!uniqueTerms.add(notEqual.term()))
                    throw new InvalidConstraintDefinitionException(format("There are duplicate constraint definitions on column '%s': %s",
                                                                          columnMetadata.name,
                                                                          notEqual));
            }
        }
    }

    private static class Value implements Comparable<Value>
    {
        final AbstractType<?> type;
        final ByteBuffer buffer;

        public Value(AbstractType<?> type, ByteBuffer buffer)
        {
            this.type = type;
            this.buffer = buffer;
        }

        @Override
        public int compareTo(Value other)
        {
            return type.compare(buffer, other.buffer);
        }

        @Override
        public boolean equals(Object o)
        {
            if (this == o)
                return true;
            if (!(o instanceof Value))
                return false;
            Value other = (Value) o;
            return type.equals(other.type) && type.compare(buffer, other.buffer) == 0;
        }

        @Override
        public int hashCode()
        {
            // not the buffer: values which compare as equal can differ in bytes, e.g. decimals 1.0 and 1.00
            return type.hashCode();
        }
    }

    private void ensureSatisfiability(ColumnMetadata columnMetadata,
                                      String constraintName,
                                      List<CONSTRAINT_TYPE> allConstraints)
    {
        ensureSupportedCombination(columnMetadata, constraintName, allConstraints);

        // the type of a clustering column in descending order compares in reverse, values are ordered by its base type
        AbstractType<?> returnType = returnType(columnMetadata).unwrap();
        // counters are longs, but their type can not compare values
        if (returnType instanceof CounterColumnType)
            returnType = LongType.instance;

        RangeSet<Value> allowed = TreeRangeSet.create();
        allowed.add(possibleValues(returnType, allConstraints));

        for (CONSTRAINT_TYPE constraint : allConstraints)
        {
            Value value;
            try
            {
                ByteBuffer bytes = returnType.fromString(ParseUtils.unquote(constraint.term()));
                // some types parse an empty term to an empty buffer, which is not a value and can not be compared
                if (!bytes.hasRemaining())
                    return;
                value = new Value(returnType, bytes);
            }
            catch (MarshalException e)
            {
                // a term which is not a value of the type is reported when the constraint is prepared
                return;
            }

            switch (constraint.relationType())
            {
                case GT : allowed.remove(Range.atMost(value));      break;
                case GTE: allowed.remove(Range.lessThan(value));    break;
                case LT : allowed.remove(Range.atLeast(value));     break;
                case LTE: allowed.remove(Range.greaterThan(value)); break;
                case NEQ: allowed.remove(Range.singleton(value));   break;
                case EQ:
                    allowed.remove(Range.lessThan(value));
                    allowed.remove(Range.greaterThan(value));
                    break;
                default:
                    throw new IllegalStateException("Unsupported operator " + constraint.relationType());
            }
        }

        if (allowed.asRanges().stream().noneMatch(AbstractFunctionSatisfiabilityChecker::hasValues))
            throw new InvalidConstraintDefinitionException(format("Constraints of %s are not satisfiable: %s",
                                                                  constraintName,
                                                                  describe(columnMetadata, allConstraints)));
    }

    /**
     * Rejects constraints of which one makes another redundant: two lower bounds (> and >=), two upper bounds
     * (< and <=), or an equality together with any other constraint.
     */
    private void ensureSupportedCombination(ColumnMetadata columnMetadata,
                                            String constraintName,
                                            List<CONSTRAINT_TYPE> allConstraints)
    {
        int lowerBounds = 0;
        int upperBounds = 0;
        int equalities = 0;

        for (CONSTRAINT_TYPE constraint : allConstraints)
        {
            switch (constraint.relationType())
            {
                case GT:
                case GTE:
                    lowerBounds++;
                    break;
                case LT:
                case LTE:
                    upperBounds++;
                    break;
                case EQ:
                    equalities++;
                    break;
                default:
                    break;
            }
        }

        if (lowerBounds > 1 || upperBounds > 1 || (equalities > 0 && allConstraints.size() > 1))
            throw new InvalidConstraintDefinitionException(format("Constraints combination of %s is not supported: %s",
                                                                  constraintName,
                                                                  describe(columnMetadata, allConstraints)));
    }

    /**
     * @return the constraints as listed in messages, e.g. "a_column > 5, a_column < 3"
     */
    private String describe(ColumnMetadata columnMetadata, List<CONSTRAINT_TYPE> constraints)
    {
        StringJoiner joiner = new StringJoiner(", ");
        for (CONSTRAINT_TYPE constraint : constraints)
            joiner.add(columnMetadata.name + " " + constraint.relationType() + ' ' + constraint.term());
        return joiner.toString();
    }

    /**
     * @return all values of the type: from its smallest to its largest value for the types which have them,
     *         unbounded for the others (varint, decimal, float, double)
     */
    private static Range<Value> valuesOf(AbstractType<?> type)
    {
        if (type instanceof ByteType)
            return between(type, ByteType.instance.decompose(Byte.MIN_VALUE), ByteType.instance.decompose(Byte.MAX_VALUE));
        if (type instanceof ShortType)
            return between(type, ShortType.instance.decompose(Short.MIN_VALUE), ShortType.instance.decompose(Short.MAX_VALUE));
        if (type instanceof Int32Type)
            return between(type, Int32Type.instance.decompose(Integer.MIN_VALUE), Int32Type.instance.decompose(Integer.MAX_VALUE));
        if (type instanceof LongType || type instanceof CounterColumnType)
            return between(type, LongType.instance.decompose(Long.MIN_VALUE), LongType.instance.decompose(Long.MAX_VALUE));
        // milliseconds since the epoch
        if (type instanceof TimestampType)
            return between(type, TimestampType.instance.decompose(new Date(Long.MIN_VALUE)), TimestampType.instance.decompose(new Date(Long.MAX_VALUE)));
        // nanoseconds since midnight, 00:00:00 to 23:59:59.999999999
        if (type instanceof TimeType)
            return between(type, TimeType.instance.decompose(0L), TimeType.instance.decompose(TimeUnit.DAYS.toNanos(1) - 1));
        // days as an unsigned int with the epoch in its middle, 0 to 2^32 - 1
        if (type instanceof SimpleDateType)
            return between(type, SimpleDateType.instance.decompose(0), SimpleDateType.instance.decompose(-1));

        return Range.all();
    }

    private static Range<Value> between(AbstractType<?> type, ByteBuffer smallest, ByteBuffer largest)
    {
        return Range.closed(new Value(type, smallest), new Value(type, largest));
    }

    /**
     * @return the value as a whole number for types whose values are whole numbers, null for the others
     */
    private static BigInteger asInteger(Value value)
    {
        Object composed = value.type.compose(value.buffer);

        // varint
        if (composed instanceof BigInteger)
            return (BigInteger) composed;

        // days, ordered as an unsigned int
        if (value.type instanceof SimpleDateType)
            return BigInteger.valueOf(Integer.toUnsignedLong((Integer) composed));

        // tinyint, smallint, int, bigint, counter, time
        if (composed instanceof Byte
            || composed instanceof Short
            || composed instanceof Integer
            || composed instanceof Long)
            return BigInteger.valueOf(((Number) composed).longValue());

        // timestamp, in milliseconds
        if (composed instanceof Date)
            return BigInteger.valueOf(((Date) composed).getTime());

        // decimal, float, double
        return null;
    }

    /**
     * @return false when no value of the type lies in the range, e.g. x > 5 AND x < 6 for an int
     */
    private static boolean hasValues(Range<Value> range)
    {
        if (!range.hasLowerBound() || !range.hasUpperBound())
            return true;
        if (range.lowerBoundType() == BoundType.CLOSED || range.upperBoundType() == BoundType.CLOSED)
            return true;

        BigInteger lower = asInteger(range.lowerEndpoint());
        BigInteger upper = asInteger(range.upperEndpoint());
        if (lower == null || upper == null)
            return true;

        return upper.subtract(lower).compareTo(BigInteger.ONE) > 0;
    }

    public static final AbstractFunctionSatisfiabilityChecker<ScalarColumnConstraint> SCALAR_SATISFIABILITY_CHECKER = new AbstractFunctionSatisfiabilityChecker<>()
    {
        @Override
        public Pair<List<ScalarColumnConstraint>, List<ScalarColumnConstraint>> categorizeConstraints(List<ColumnConstraint<?>> constraints, String functionName)
        {
            List<ScalarColumnConstraint> scalars = new LinkedList<>();
            List<ScalarColumnConstraint> notEqualScalars = new LinkedList<>();

            for (ColumnConstraint<?> columnConstraint : constraints)
            {
                if (columnConstraint.getConstraintType() == ColumnConstraint.ConstraintType.SCALAR)
                {
                    ScalarColumnConstraint scalarColumnConstraint = (ScalarColumnConstraint) columnConstraint;
                    scalars.add(scalarColumnConstraint);
                    if (scalarColumnConstraint.relationType() == NEQ)
                        notEqualScalars.add(scalarColumnConstraint);
                }
            }

            return Pair.create(scalars, notEqualScalars);
        }

        @Override
        AbstractType<?> returnType(ColumnMetadata metadata)
        {
            // function constraints will always have terms of int32 type
            // unlike scalar constraints where it will be a type of column
            return metadata.type;
        }
    };

    public static final AbstractFunctionSatisfiabilityChecker<FunctionColumnConstraint> FUNCTION_SATISFIABILITY_CHECKER = new AbstractFunctionSatisfiabilityChecker<>()
    {
        @Override
        public Pair<List<FunctionColumnConstraint>, List<FunctionColumnConstraint>> categorizeConstraints(List<ColumnConstraint<?>> constraints, String functionName)
        {
            List<FunctionColumnConstraint> funnctionColumnConstraints = new LinkedList<>();
            List<FunctionColumnConstraint> notEqualConstraints = new LinkedList<>();

            for (ColumnConstraint<?> columnConstraint : constraints)
            {
                if (columnConstraint.getConstraintType() != FUNCTION)
                    continue;

                FunctionColumnConstraint functionColumnConstraint = (FunctionColumnConstraint) columnConstraint;

                ConstraintFunction function = functionColumnConstraint.function();

                if (!function.name.equals(functionName))
                    continue;

                funnctionColumnConstraints.add(functionColumnConstraint);
                if (functionColumnConstraint.relationType() == NEQ)
                    notEqualConstraints.add(functionColumnConstraint);
            }

            return Pair.create(funnctionColumnConstraints, notEqualConstraints);
        }

        @Override
        AbstractType<?> returnType(ColumnMetadata columnMetadata)
        {
            return Int32Type.instance;
        }

        @Override
        Range<Value> possibleValues(AbstractType<?> returnType, List<FunctionColumnConstraint> constraints)
        {
            Range<Value> ofType = valuesOf(returnType);
            // all constraints are of the same function, see categorizeConstraints
            Integer smallest = constraints.get(0).function().smallestResult();
            if (smallest == null)
                return ofType;

            return ofType.intersection(Range.atLeast(new Value(returnType, Int32Type.instance.decompose(smallest))));
        }
    };
}
