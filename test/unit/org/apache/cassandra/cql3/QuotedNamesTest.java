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
package org.apache.cassandra.cql3;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.assertj.core.api.SoftAssertions;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.EmptyType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.MapType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UserType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.schema.CQLTypeParser;
import org.apache.cassandra.schema.Types;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;
import static org.junit.Assert.assertEquals;

/**
 * Tests that names are quoted when they would be read as something else without quotes.
 */
public class QuotedNamesTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    private static List<String> names()
    {
        List<String> names = new ArrayList<>(Cql_Parser.reservedTypeNames);
        for (Field field : Cql_Lexer.class.getDeclaredFields())
            if (Modifier.isStatic(field.getModifiers()) && field.getName().startsWith("K_"))
                names.add(toLowerCaseLocalized(field.getName().substring(2)));
        Collections.addAll(names, "true", "false", "nan", "infinity", "p1y", "empty", "a", "Upper", "with space", "quo\"te", "1a");
        return names;
    }

    @Test
    public void testUserTypeNames()
    {
        SoftAssertions asserts = new SoftAssertions();
        for (String name : names())
        {
            UserType multiCellType = new UserType("ks", ByteBufferUtil.bytes(name), Collections.singletonList(FieldIdentifier.forUnquoted("f")), Collections.singletonList(Int32Type.instance), true);
            for (AbstractType<?> type : new AbstractType<?>[]{ multiCellType, multiCellType.freeze() })
            {
                String text = type.asCQL3Type().toString();
                AbstractType<?> parsed = null;
                try
                {
                    parsed = CQLTypeParser.parse("ks", text, Types.of(multiCellType));
                }
                catch (RuntimeException e)
                {
                    // reported below
                }
                asserts.assertThat((Object) parsed).describedAs(text).isEqualTo(type);
            }
        }
        asserts.assertAll();
    }

    @Test
    public void testEmptyTypeInsideOtherTypes()
    {
        for (AbstractType<?> type : new AbstractType<?>[]{ new TupleType(Arrays.asList(EmptyType.instance, Int32Type.instance)),
                                                           ListType.getInstance(EmptyType.instance, false),
                                                           ListType.getInstance(EmptyType.instance, true),
                                                           MapType.getInstance(Int32Type.instance, new TupleType(Arrays.asList(EmptyType.instance)), true),
                                                           VectorType.getInstance(new TupleType(Arrays.asList(EmptyType.instance)), 2) })
            assertEquals(type, CQLTypeParser.parse("ks", type.asCQL3Type().toString(), Types.none()));
    }

    @Test
    public void testIdentifiers()
    {
        SoftAssertions asserts = new SoftAssertions();
        for (String name : names())
        {
            String quoted = ColumnIdentifier.maybeQuote(name);
            asserts.assertThatCode(() -> QueryProcessor.parseStatement(String.format("ALTER TABLE %1$s.%1$s ADD %1$s int", quoted)))
                   .describedAs(quoted)
                   .doesNotThrowAnyException();
        }
        asserts.assertAll();
    }
}
