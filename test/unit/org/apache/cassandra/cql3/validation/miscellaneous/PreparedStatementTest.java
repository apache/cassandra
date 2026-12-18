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
package org.apache.cassandra.cql3.validation.miscellaneous;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.messages.ResultMessage;

public class PreparedStatementTest extends CQLTester
{
    private static final int NUM_THREADS = 50;
    private final CountDownLatch startLatch = new CountDownLatch(1);
    private final CountDownLatch finishLatch = new CountDownLatch(NUM_THREADS);

    @Test
    public void testPreparedStatementStaysInCache() throws Throwable
    {
        execute("CREATE TABLE " + KEYSPACE + ".test_fullyqualified(a int primary key, b int)");

        ClientState state = ClientState.forInternalCalls();
        Assert.assertEquals(0, QueryProcessor.preparedStatementsCount());
        final ResultMessage.Prepared[] preparedSelect = new ResultMessage.Prepared[NUM_THREADS];
        AtomicBoolean preparedStatementPresentInCache = new AtomicBoolean(true);
        for (int i = 0; i < NUM_THREADS; i++)
        {
            int threadId = i;
            Thread thread = new Thread(() -> {
                try
                {
                    // Wait until the start signal is given
                    startLatch.await();

                    // Code to be executed in each thread
                    preparedSelect[threadId] = QueryProcessor.instance.prepare(
                    String.format("SELECT b FROM %s.test_fullyqualified where a = 10", KEYSPACE), state);
                    Assert.assertNotNull(preparedSelect[threadId].statementId);
                    if (QueryProcessor.instance.getPrepared(preparedSelect[threadId].statementId) == null)
                    {
                        preparedStatementPresentInCache.set(false);
                    }
                }
                catch (InterruptedException e)
                {
                    Thread.currentThread().interrupt();
                }
                finally
                {
                    // Signal that this thread has finished
                    finishLatch.countDown();
                }
            });
            thread.start();
        }

        // Signal all threads to start
        startLatch.countDown();

        // Wait for all threads to finish
        finishLatch.await();
        Assert.assertTrue(preparedStatementPresentInCache.get());
    }

    /**
     * CASSANDRA-17693: Using the same named bind variable for columns of incompatible types
     * should be rejected during preparation.
     *
     * For example: INSERT INTO t (id, col_text, col_int) VALUES (:id, :a, :a)
     * where col_text is text and col_int is int: the :a variable cannot be both types.
     */
    @Test
    public void testReusedNamedBindVariableWithIncompatibleTypes() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text text, col_int int)");

        String query = formatQuery("INSERT INTO %s (id, col_text, col_int) VALUES (:id, :a, :a)");
        ClientState state = ClientState.forInternalCalls();

        try
        {
            QueryProcessor.instance.prepare(query, state);
            Assert.fail("Expected InvalidRequestException for bind variable :a used with incompatible types text and int");
        }
        catch (InvalidRequestException e)
        {
            Assert.assertTrue("Error should mention the conflicting bind variable",
                              e.getMessage().contains("'a'"));
            Assert.assertTrue("Error should mention incompatible types",
                              e.getMessage().contains("incompatible types"));
        }
    }

    /**
     * CASSANDRA-17693: Reusing a named bind variable for columns of the same type should still be accepted.
     */
    @Test
    public void testReusedNamedBindVariableWithCompatibleTypes() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text1 text, col_text2 text)");

        String query = formatQuery("INSERT INTO %s (id, col_text1, col_text2) VALUES (:id, :a, :a)");
        ClientState state = ClientState.forInternalCalls();

        // Should succeed, as :a is used for two text columns, which is compatible
        ResultMessage.Prepared prepared = QueryProcessor.instance.prepare(query, state);
        Assert.assertNotNull(prepared);
    }

    /**
     * CASSANDRA-17693: When a named bind variable is reused across 3+ columns and only the third
     * conflicts, preparation should still be rejected.
     */
    @Test
    public void testReusedNamedBindVariableThirdColumnConflicts() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text1 text, col_text2 text, col_int int)");

        String query = formatQuery("INSERT INTO %s (id, col_text1, col_text2, col_int) VALUES (:id, :a, :a, :a)");
        ClientState state = ClientState.forInternalCalls();

        try
        {
            QueryProcessor.instance.prepare(query, state);
            Assert.fail("Expected InvalidRequestException for bind variable :a used with incompatible types");
        }
        catch (InvalidRequestException e)
        {
            Assert.assertTrue("Error should mention the conflicting bind variable",
                              e.getMessage().contains("'a'"));
            Assert.assertTrue("Error should mention incompatible types",
                              e.getMessage().contains("incompatible types"));
        }
    }

    /**
     * CASSANDRA-17693: When multiple named bind variables are used and only one pair conflicts,
     * the conflicting pair should be rejected without affecting the valid ones.
     */
    @Test
    public void testMultipleBindVariablesOnlyOneConflicts() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text1 text, col_text2 text, col_int int)");

        // :b is used for compatible columns (text, text), but :a is used for incompatible columns (text, int)
        String query = formatQuery("INSERT INTO %s (id, col_text1, col_int, col_text2) VALUES (:id, :a, :a, :b)");
        ClientState state = ClientState.forInternalCalls();

        try
        {
            QueryProcessor.instance.prepare(query, state);
            Assert.fail("Expected InvalidRequestException for bind variable :a used with incompatible types");
        }
        catch (InvalidRequestException e)
        {
            Assert.assertTrue("Error should mention the conflicting bind variable",
                              e.getMessage().contains("'a'"));
        }
    }

    /**
     * CASSANDRA-17693: Reusing a named bind variable for ascii and text columns should be accepted,
     * since text (UTF8Type) is compatible with ascii (AsciiType).
     */
    @Test
    public void testReusedNamedBindVariableWithAsciiAndText() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_ascii ascii, col_text text)");

        String query = formatQuery("INSERT INTO %s (id, col_text, col_ascii) VALUES (:id, :a, :a)");
        ClientState state = ClientState.forInternalCalls();

        // Should succeed, as text is compatible with ascii
        ResultMessage.Prepared prepared = QueryProcessor.instance.prepare(query, state);
        Assert.assertNotNull(prepared);
    }

    /**
     * CASSANDRA-17693: The check must not depend on the order in which the columns are specified.
     */
    @Test
    public void testReusedNamedBindVariableDoesNotDependOnColumnOrder() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_ascii ascii, col_text text, col_int int)");

        assertPrepareSucceeds("INSERT INTO %s (id, col_ascii, col_text) VALUES (:id, :a, :a)");
        assertPrepareSucceeds("INSERT INTO %s (id, col_text, col_ascii) VALUES (:id, :a, :a)");

        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_int, col_text) VALUES (:id, :a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_text, col_int) VALUES (:id, :a, :a)");
    }

    /**
     * CASSANDRA-17693: An INSERT registers the markers of its regular columns before the ones of its primary key
     * columns. A conflict between a primary key column and a regular column must be detected whatever the position
     * of the columns in the statement.
     */
    @Test
    public void testReusedNamedBindVariableOnPrimaryKeyAndRegularColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text text, col_int int)");

        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_text) VALUES (:a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (col_text, id) VALUES (:a, :a)");

        assertPrepareSucceeds("INSERT INTO %s (id, col_int) VALUES (:a, :a)");
    }

    /**
     * CASSANDRA-17693: The clustering order of a column has no impact on the values that can be bound to it.
     */
    @Test
    public void testReusedNamedBindVariableWithReversedClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, v int, t text, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");

        assertPrepareSucceeds("INSERT INTO %s (pk, ck, v) VALUES (:pk, :a, :a)");
        assertPrepareSucceeds("UPDATE %s SET v = :a WHERE pk = :pk AND ck = :a");
        assertPrepareSucceeds("SELECT * FROM %s WHERE pk = :a AND ck = :a");

        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (pk, ck, t) VALUES (:pk, :a, :a)");
    }

    /**
     * CASSANDRA-17693: The marker of an IN restriction on a clustering column is a list of the type of the column, so
     * the clustering order must be ignored in the elements of the list too.
     */
    @Test
    public void testReusedNamedBindVariableWithInMarkerOnReversedClusteringColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (pk int, ck int, l list<int>, lt list<text>, PRIMARY KEY (pk, ck)) WITH CLUSTERING ORDER BY (ck DESC)");

        assertPrepareSucceeds("SELECT * FROM %s WHERE pk IN :a AND ck IN :a");
        assertPrepareSucceeds("UPDATE %s SET l = :a WHERE pk = :pk AND ck IN :a");

        assertPrepareRejectsReuseOf("a", "UPDATE %s SET lt = :a WHERE pk = :pk AND ck IN :a");
    }

    /**
     * CASSANDRA-17693: The check applies to all the statements, not only to INSERT.
     */
    @Test
    public void testReusedNamedBindVariableInOtherStatements() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text text, col_int int)");

        assertPrepareRejectsReuseOf("a", "UPDATE %s SET col_text = :a WHERE id = :a");
        assertPrepareRejectsReuseOf("a", "SELECT * FROM %s WHERE id = :a AND col_text = :a ALLOW FILTERING");
        assertPrepareRejectsReuseOf("a", "DELETE FROM %s WHERE id = :a IF col_text = :a");

        assertPrepareSucceeds("UPDATE %s SET col_int = :a WHERE id = :a");
        assertPrepareSucceeds("SELECT * FROM %s WHERE id = :a AND col_int = :a ALLOW FILTERING");
    }

    /**
     * CASSANDRA-17693: Whether a collection is frozen or not has no impact on the values that can be bound to it,
     * and a counter update binds a bigint.
     */
    @Test
    public void testReusedNamedBindVariableWithFrozenCollectionAndCounter() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, l list<int>, fl frozen<list<int>>, ft frozen<list<text>>)");

        assertPrepareSucceeds("INSERT INTO %s (id, l, fl) VALUES (:id, :a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, l, ft) VALUES (:id, :a, :a)");

        createTable("CREATE TABLE %s (id bigint PRIMARY KEY, c counter)");

        assertPrepareSucceeds("UPDATE %s SET c = c + :a WHERE id = :a");
    }

    /**
     * CASSANDRA-17693: Positional markers are independent of each other and are not affected by the check.
     */
    @Test
    public void testPositionalBindMarkersAreNotAffected() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text text, col_int int)");

        assertPrepareSucceeds("INSERT INTO %s (id, col_text, col_int) VALUES (?, ?, ?)");
    }

    /**
     * CASSANDRA-17693: The compatibility of the types is not transitive. A blob can hold the same value as an int or
     * as a text, so a type must be checked against all the types already bound to the marker and not only the first.
     */
    @Test
    public void testReusedNamedBindVariableWithNonTransitiveCompatibility() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_blob blob, col_int int, col_text text)");

        assertPrepareSucceeds("INSERT INTO %s (id, col_blob, col_int) VALUES (:id, :a, :a)");
        assertPrepareSucceeds("INSERT INTO %s (id, col_blob, col_text) VALUES (:id, :a, :a)");

        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_blob, col_int, col_text) VALUES (:id, :a, :a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_blob, col_text, col_int) VALUES (:id, :a, :a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_int, col_blob, col_text) VALUES (:id, :a, :a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_int, col_text, col_blob) VALUES (:id, :a, :a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_text, col_blob, col_int) VALUES (:id, :a, :a, :a)");
        assertPrepareRejectsReuseOf("a", "INSERT INTO %s (id, col_text, col_int, col_blob) VALUES (:id, :a, :a, :a)");
    }

    /**
     * CASSANDRA-17693: The statements of a batch share their bind markers, so the check applies across them.
     */
    @Test
    public void testReusedNamedBindVariableAcrossBatchStatements() throws Throwable
    {
        createTable("CREATE TABLE %s (id int PRIMARY KEY, col_text text, col_int int)");

        assertPrepareRejectsReuseOf("a", "BEGIN BATCH " +
                                         "UPDATE %1$s SET col_text = :a WHERE id = :id; " +
                                         "UPDATE %1$s SET col_int = :a WHERE id = :id; " +
                                         "APPLY BATCH");

        assertPrepareSucceeds("BEGIN BATCH " +
                              "UPDATE %1$s SET col_int = :a WHERE id = :id; " +
                              "INSERT INTO %1$s (id, col_int) VALUES (:id, :a); " +
                              "APPLY BATCH");
    }

    private void assertPrepareSucceeds(String query)
    {
        ResultMessage.Prepared prepared = QueryProcessor.instance.prepare(formatQuery(query), ClientState.forInternalCalls());
        Assert.assertNotNull(prepared);
    }

    private void assertPrepareRejectsReuseOf(String variable, String query)
    {
        try
        {
            QueryProcessor.instance.prepare(formatQuery(query), ClientState.forInternalCalls());
            Assert.fail("Expected the reuse of bind variable :" + variable + " to be rejected in: " + query);
        }
        catch (InvalidRequestException e)
        {
            String expected = "Bind variable '" + variable + "' is used for columns of incompatible types";
            Assert.assertTrue(e.getMessage(), e.getMessage().contains(expected));
        }
    }
}
