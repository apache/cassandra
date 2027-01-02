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

package org.apache.cassandra.index.sai.cql;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.FBUtilities;

public class MapEntryTermSizeTest extends SAITester
{
    private static final String UNENCODABLE = "u".repeat(FBUtilities.MAX_UNSIGNED_SHORT + 1);

    private static String overFrozenFailThreshold()
    {
        return "o".repeat((int) DatabaseDescriptor.getGuardrailsConfig().getSaiFrozenTermSizeFailThreshold().toBytes());
    }

    @Test
    public void testOversizedEntriesSkippedOnBuildAndCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, text>)");
        String oversized = overFrozenFailThreshold();

        execute("INSERT INTO %s (k, m) VALUES (0, {'a': 'small'})");
        execute("INSERT INTO %s (k, m) VALUES (1, ?)", map("a", "small", "b", oversized));
        execute("INSERT INTO %s (k, m) VALUES (2, ?)", map("a", "small", "c", UNENCODABLE));
        execute("INSERT INTO %s (k, m) VALUES (3, ?)", map("a", "small", UNENCODABLE, "v"));
        flush();

        createIndex("CREATE INDEX ON %s (ENTRIES(m)) USING 'sai'");

        assertRowCount(execute("SELECT k FROM %s WHERE m['a'] = 'small'"), 4);
        assertEmpty(execute("SELECT k FROM %s WHERE m['b'] = ?", oversized));

        execute("INSERT INTO %s (k, m) VALUES (4, {'a': 'small'})");
        flush();
        compact();

        assertRowCount(execute("SELECT k FROM %s WHERE m['a'] = 'small'"), 5);
        assertEmpty(execute("SELECT k FROM %s WHERE m['b'] = ?", oversized));
    }

    @Test
    public void testUnencodableEntryQueryRejected() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, text>)");
        createIndex("CREATE INDEX ON %s (ENTRIES(m)) USING 'sai'");

        assertInvalidMessage("too large to encode", "SELECT k FROM %s WHERE m['c'] = ?", UNENCODABLE);
        assertInvalidMessage("too large to encode", "SELECT k FROM %s WHERE m[?] = 'v'", UNENCODABLE);
    }

    @Test
    public void testFilteringRowWithUnencodableEntry() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, text>)");
        createIndex("CREATE INDEX ON %s (VALUES(m)) USING 'sai'");

        execute("INSERT INTO %s (k, m) VALUES (0, ?)", map("a", "x", "c", UNENCODABLE));
        execute("INSERT INTO %s (k, m) VALUES (1, {'a': 'y', 'b': 'x'})");

        String query = "SELECT k FROM %s WHERE m CONTAINS 'x' AND m['a'] = 'x' ALLOW FILTERING";
        assertRows(execute(query), row(0));
        flush();
        assertRows(execute(query), row(0));
    }
}
