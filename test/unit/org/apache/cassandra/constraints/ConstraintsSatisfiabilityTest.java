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

import java.util.List;

import org.assertj.core.api.ThrowableAssert;
import org.junit.Test;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.constraints.ColumnConstraint;
import org.apache.cassandra.cql3.constraints.ColumnConstraints;
import org.apache.cassandra.cql3.constraints.FunctionColumnConstraint;
import org.apache.cassandra.cql3.constraints.InvalidConstraintDefinitionException;
import org.apache.cassandra.cql3.constraints.ScalarColumnConstraint;
import org.apache.cassandra.cql3.constraints.ScalarColumnConstraint.Raw;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.CounterColumnType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.schema.ColumnMetadata;

import static java.util.List.of;
import static org.apache.cassandra.cql3.Operator.EQ;
import static org.apache.cassandra.cql3.Operator.GT;
import static org.apache.cassandra.cql3.Operator.GTE;
import static org.apache.cassandra.cql3.Operator.LT;
import static org.apache.cassandra.cql3.Operator.LTE;
import static org.apache.cassandra.cql3.Operator.NEQ;
import static org.apache.cassandra.cql3.constraints.ScalarColumnConstraint.SUPPORTED_OPERATORS;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ConstraintsSatisfiabilityTest
{
    private static final ColumnIdentifier columnIdentifier = new ColumnIdentifier("a_column", false);
    private static final ColumnIdentifier lengthFunctionIdentifier = new ColumnIdentifier("LENGTH", false);
    private static final ColumnIdentifier octetLengthFunctionIdentifier = new ColumnIdentifier("OCTET_LENGTH", false);
    private static final ColumnMetadata regularIntColumn = new ColumnMetadata("a", "b", columnIdentifier, IntegerType.instance, ColumnMetadata.NO_UNIQUE_ID, -1, ColumnMetadata.Kind.REGULAR, null);
    private static final ColumnMetadata regularStringColumn = new ColumnMetadata("a", "b", columnIdentifier, UTF8Type.instance, ColumnMetadata.NO_UNIQUE_ID, -1, ColumnMetadata.Kind.REGULAR, null);

    @Test
    public void testScalarSatisfiability() throws Throwable
    {
        run(this::scalar, regularIntColumn);
    }

    @Test
    public void testLengthSatisfiability() throws Throwable
    {
        run(this::length, regularStringColumn);
    }

    private <T> void run(QuadFunction<T> quadFunction, ColumnMetadata columnMetadata) throws Throwable
    {
        for (Operator op1 : SUPPORTED_OPERATORS)
        {
            for (Operator op2 : SUPPORTED_OPERATORS)
            {
                if (op1 == op2)
                {
                    if (op1 == NEQ)
                    {
                        // a_column != 0 and a_column != 10 -> valid
                        check(op1, 50, op2, 100, quadFunction, null, columnMetadata);
                        // does not make sense to check twice
                        // check a_column != 0 and a_column != 0
                        check(op1, 0, op2, 0, quadFunction, "There are duplicate constraint definitions on column", columnMetadata);
                    }
                    else
                        check(op1, 50, op2, 100, quadFunction, "There are duplicate constraint definitions on column", columnMetadata);
                }
                else if ((op1 == GT && op2 == GTE) ||
                         (op1 == GTE && op2 == GT) ||
                         (op1 == LT && op2 == LTE) ||
                         (op1 == LTE && op2 == LT) ||
                         (op1 == EQ || op2 == EQ))
                {
                    check(op1, 50, op2, 100, quadFunction, "not supported", columnMetadata);
                }
                else if ((op1 == LTE && op2 == GT) ||
                         (op1 == LT && op2 == GT) ||
                         (op1 == LTE && op2 == GTE) ||
                         (op1 == LT && op2 == GTE))
                {
                    check(op1, 50, op2, 100, quadFunction, "are not satisfiable", columnMetadata);
                }
                else if ((op1 == GT && op2 == LTE) ||
                         (op1 == GT && op2 == LT) ||
                         (op1 == GTE && op2 == LTE) ||
                         (op1 == GTE && op2 == LT))
                {
                    check(op1, 50, op2, 100, quadFunction, null, columnMetadata);
                }
                else if ((op1 == GT && op2 == LTE) ||
                         (op1 == GT && op2 == LT) ||
                         (op1 == GTE && op2 == LTE) ||
                         (op1 == GTE && op2 == LT))
                {
                    check(op1, 0, op2, 100, quadFunction, null, columnMetadata);
                }
                else if (!(op1 == NEQ || op2 == NEQ))
                {
                    check(op1, 50, op2, 100, quadFunction, null, columnMetadata);
                }
                else
                {
                    // this is valid
                    // a_column < 0, a_column != 10
                }
            }
        }
    }

    @Test
    public void testNumberOfScalarConstraints()
    {
        // one
        new ColumnConstraints(of(scalar(LT, 5))).validate(regularIntColumn);

        // two
        new ColumnConstraints(of(scalar(LT, 5), scalar(GT, 0))).validate(regularIntColumn);

        // three - invalid

        assertThatThrownBy(() -> new ColumnConstraints(of(scalar(LT, 5), scalar(GT, 0), scalar(GTE, 0))).validate(regularIntColumn))
        .hasMessage("There can not be more than 2 constraints (not including non-equal relations) on a column 'a_column' but you have specified 3");

        // valid
        new ColumnConstraints(of(scalar(LT, 5), scalar(GT, 0), scalar(NEQ, 3))).validate(regularIntColumn);

        // valid, because NEQs have different terms
        new ColumnConstraints(of(scalar(LT, 5), scalar(GT, 0), scalar(NEQ, 3), scalar(NEQ, 4))).validate(regularIntColumn);

        // this has duplicate a_column != 3
        assertThatThrownBy(() -> new ColumnConstraints(of(scalar(LT, 5), scalar(GT, 0), scalar(NEQ, 3), scalar(NEQ, 3))).validate(regularIntColumn))
        .hasMessage("There are duplicate constraint definitions on column 'a_column': a_column != 3");
    }

    @Test
    public void testConstraintsBeyondValuesOfType()
    {
        // type, its smallest value, its largest value
        Object[][] types = {
            { ByteType.instance, "-128", "127" },
            { ShortType.instance, "-32768", "32767" },
            { Int32Type.instance, "-2147483648", "2147483647" },
            { LongType.instance, "-9223372036854775808", "9223372036854775807" },
            { TimeType.instance, "'00:00:00.000000000'", "'23:59:59.999999999'" },
            { TimestampType.instance, "-9223372036854775808", "9223372036854775807" },
            { SimpleDateType.instance, "0", "4294967295" },
        };

        for (Object[] type : types)
        {
            ColumnMetadata column = column((AbstractType<?>) type[0]);
            String smallest = (String) type[1];
            String largest = (String) type[2];

            // every value of the type, and the limits themselves, are allowed
            new ColumnConstraints(of(scalar(GTE, smallest), scalar(LTE, largest))).validate(column);
            new ColumnConstraints(of(scalar(EQ, smallest))).validate(column);
            new ColumnConstraints(of(scalar(EQ, largest))).validate(column);
            new ColumnConstraints(of(scalar(GT, smallest))).validate(column);
            new ColumnConstraints(of(scalar(LT, largest))).validate(column);

            // nothing is above the largest value or below the smallest one
            assertNotSatisfiable(column, scalar(GT, largest));
            assertNotSatisfiable(column, scalar(LT, smallest));
            assertNotSatisfiable(column, scalar(GTE, largest), scalar(NEQ, largest));
            assertNotSatisfiable(column, scalar(LTE, smallest), scalar(NEQ, smallest));
        }

        // types without limits
        for (AbstractType<?> type : List.of(IntegerType.instance, DecimalType.instance, DoubleType.instance, FloatType.instance))
        {
            ColumnMetadata column = column(type);
            new ColumnConstraints(of(scalar(GT, "9223372036854775807"))).validate(column);
            new ColumnConstraints(of(scalar(LT, "-9223372036854775808"))).validate(column);
        }
    }

    @Test
    public void testWholeNumberGaps()
    {
        for (AbstractType<?> type : List.of(ByteType.instance, ShortType.instance, Int32Type.instance, LongType.instance, IntegerType.instance))
        {
            ColumnMetadata column = column(type);
            assertNotSatisfiable(column, scalar(GT, "5"), scalar(LT, "6"));
            assertNotSatisfiable(column, scalar(GT, "5"), scalar(LT, "8"), scalar(NEQ, "6"), scalar(NEQ, "7"));
            new ColumnConstraints(of(scalar(GT, "5"), scalar(LTE, "6"))).validate(column);
            new ColumnConstraints(of(scalar(GT, "5"), scalar(LT, "7"))).validate(column);
        }

        // there are values between 5 and 6 here
        for (AbstractType<?> type : List.of(DecimalType.instance, DoubleType.instance, FloatType.instance))
            new ColumnConstraints(of(scalar(GT, "5"), scalar(LT, "6"))).validate(column(type));
    }

    @Test
    public void testNotEqualOutsideOfBoundIsSatisfiable()
    {
        // the excluded value does not have to be one the other constraint allows
        for (ColumnMetadata column : List.of(regularIntColumn, column(Int32Type.instance)))
        {
            new ColumnConstraints(of(scalar(GT, "5"), scalar(NEQ, "3"))).validate(column);
            new ColumnConstraints(of(scalar(NEQ, "3"), scalar(GT, "5"))).validate(column);
            new ColumnConstraints(of(scalar(LT, "0"), scalar(NEQ, "10"))).validate(column);
            new ColumnConstraints(of(scalar(NEQ, "10"), scalar(LT, "0"))).validate(column);
            new ColumnConstraints(of(scalar(GTE, "5"), scalar(NEQ, "3"))).validate(column);
            new ColumnConstraints(of(scalar(LTE, "0"), scalar(NEQ, "10"))).validate(column);
        }
    }

    @Test
    public void testNotEqualsDoNotHideContradiction()
    {
        // v > 5 AND v != 3 AND v < 0 AND v != 10
        assertNotSatisfiable(regularIntColumn, scalar(GT, "5"), scalar(NEQ, "3"), scalar(LT, "0"), scalar(NEQ, "10"));
        // v > 10 AND v < 5 AND v != 7
        assertNotSatisfiable(regularIntColumn, scalar(GT, "10"), scalar(LT, "5"), scalar(NEQ, "7"));
        // the same in any order
        assertNotSatisfiable(regularIntColumn, scalar(NEQ, "7"), scalar(LT, "5"), scalar(GT, "10"));
        // and it stays valid when the bounds do leave values
        new ColumnConstraints(of(scalar(GT, "5"), scalar(LT, "10"), scalar(NEQ, "7"))).validate(regularIntColumn);
    }

    @Test
    public void testLengthIsNeverNegative()
    {
        for (ColumnIdentifier function : List.of(lengthFunctionIdentifier, octetLengthFunctionIdentifier))
        {
            // lengths of zero and more are possible
            new ColumnConstraints(of(function(function, LTE, "0"))).validate(regularStringColumn);
            new ColumnConstraints(of(function(function, EQ, "0"))).validate(regularStringColumn);
            new ColumnConstraints(of(function(function, GTE, "0"))).validate(regularStringColumn);
            new ColumnConstraints(of(function(function, GT, "-5"))).validate(regularStringColumn);
            new ColumnConstraints(of(function(function, NEQ, "-1"))).validate(regularStringColumn);
            new ColumnConstraints(of(function(function, GT, "-5"), function(function, LT, "1"))).validate(regularStringColumn);

            // negative ones are not
            assertNotSatisfiable(regularStringColumn, function(function, LT, "0"));
            assertNotSatisfiable(regularStringColumn, function(function, LTE, "-1"));
            assertNotSatisfiable(regularStringColumn, function(function, EQ, "-1"));
            assertNotSatisfiable(regularStringColumn, function(function, GT, "-5"), function(function, LT, "0"));
            assertNotSatisfiable(regularStringColumn, function(function, LTE, "0"), function(function, NEQ, "0"));
        }
    }

    @Test
    public void testEmptyTermIsLeftToPrepare()
    {
        // an empty term is not a value of these types, the checker leaves reporting it to the constraint itself
        for (AbstractType<?> type : List.of(ByteType.instance, ShortType.instance, Int32Type.instance, LongType.instance, DecimalType.instance))
        {
            try
            {
                new ColumnConstraints(of(scalar(GT, ""), scalar(LT, "5"))).validate(column(type));
            }
            catch (InvalidConstraintDefinitionException e)
            {
                // reporting the term is fine, failing any other way is not
            }
        }
    }

    @Test
    public void testDescendingClusteringColumn()
    {
        for (AbstractType<?> base : List.of(Int32Type.instance, ByteType.instance))
        {
            ColumnMetadata column = new ColumnMetadata("a", "b", columnIdentifier, ReversedType.getInstance(base), ColumnMetadata.NO_UNIQUE_ID, -1, ColumnMetadata.Kind.CLUSTERING, null);
            assertNotSatisfiable(column, scalar(GT, "5"), scalar(LT, "6"));
            assertNotSatisfiable(column, scalar(GT, "10"), scalar(LT, "5"));
            assertNotSatisfiable(column, scalar(GT, "127"));
            new ColumnConstraints(of(scalar(GT, "5"), scalar(LT, "8"))).validate(column);
        }
    }

    @Test
    public void testCounterAndDecimalColumns()
    {
        ColumnMetadata counter = column(CounterColumnType.instance);
        assertNotSatisfiable(counter, scalar(GT, "9223372036854775807"));
        assertNotSatisfiable(counter, scalar(GT, "5"), scalar(LT, "6"));
        new ColumnConstraints(of(scalar(GT, "5"), scalar(LT, "7"))).validate(counter);

        for (AbstractType<?> type : List.of(DecimalType.instance, DoubleType.instance, FloatType.instance))
        {
            ColumnMetadata column = column(type);
            assertNotSatisfiable(column, scalar(GT, "5.5"), scalar(LT, "5.5"));
            assertNotSatisfiable(column, scalar(GTE, "5.5"), scalar(LTE, "5.5"), scalar(NEQ, "5.5"));
            new ColumnConstraints(of(scalar(GT, "5.5"), scalar(LT, "5.6"))).validate(column);
            new ColumnConstraints(of(scalar(GTE, "5.5"), scalar(LTE, "5.5"))).validate(column);
        }
    }

    private static FunctionColumnConstraint function(ColumnIdentifier function, Operator operator, String term)
    {
        return new FunctionColumnConstraint.Raw(function, List.of(), operator, term).prepare();
    }

    private static void assertNotSatisfiable(ColumnMetadata column, ColumnConstraint<?>... constraints)
    {
        assertThatThrownBy(() -> new ColumnConstraints(List.of(constraints)).validate(column))
        .describedAs("%s on %s", List.of(constraints), column.type.asCQL3Type())
        .isInstanceOf(InvalidConstraintDefinitionException.class)
        .hasMessageContaining("are not satisfiable");
    }

    private static ColumnMetadata column(AbstractType<?> type)
    {
        return new ColumnMetadata("a", "b", columnIdentifier, type, ColumnMetadata.NO_UNIQUE_ID, -1, ColumnMetadata.Kind.REGULAR, null);
    }

    private static ScalarColumnConstraint scalar(Operator operator, String term)
    {
        return new Raw(columnIdentifier, operator, term).prepare();
    }

    private interface QuadFunction<T>
    {
        ColumnConstraints f(Operator op1, Integer term1, Operator o2, Integer term2);
    }

    private <T> void check(Operator operator,
                           Integer term,
                           Operator operator2,
                           Integer term2,
                           QuadFunction<T> quadFunction,
                           String exceptionMessage,
                           ColumnMetadata columnMetadata) throws Throwable
    {
        ThrowableAssert.ThrowingCallable callable = () -> quadFunction.f(operator, term, operator2, term2).validate(columnMetadata);

        if (exceptionMessage != null)
            assertThatThrownBy(callable).hasMessageContaining(exceptionMessage);
        else
            callable.call();
    }

    private ColumnConstraints scalar(Operator operator, Integer term, Operator operator2, Integer term2)
    {
        return new ColumnConstraints(of(scalar(operator, term),
                                        scalar(operator2, term2)));
    }

    private ScalarColumnConstraint scalar(Operator operator, Integer term)
    {
        return new Raw(columnIdentifier, operator, term.toString()).prepare();
    }

    private FunctionColumnConstraint length(Operator operator, Integer term)
    {
        return new FunctionColumnConstraint.Raw(lengthFunctionIdentifier,
                                                List.of(),
                                                operator,
                                                term.toString()).prepare();
    }

    private ColumnConstraints length(Operator operator, Integer term, Operator operator2, Integer term2)
    {
        return new ColumnConstraints(of(length(operator, term),
                                        length(operator2, term2)));
    }
}
