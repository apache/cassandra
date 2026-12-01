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

package org.apache.cassandra.index.sai.plan;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.SSTableIndex;
import org.apache.cassandra.index.sai.disk.v1.V1SSTableIndex;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.Expression.quote;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

public class QueryViewBuilderReferenceTest extends SAITester
{
    private static final AtomicInteger REFERENCE_CALLS = new AtomicInteger();
    private static final AtomicInteger RELEASE_CALLS = new AtomicInteger();

    @Before
    public void setUpTableAndIndexes()
    {
        createTable("CREATE TABLE %s (pk int, ck int, v set<int>, m map<int, text>, k map<int, int>, x int, y int, PRIMARY KEY (pk, ck))");
        createIndex("CREATE INDEX ON %s(values(v)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(entries(m)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(keys(k)) USING 'sai'");
        createIndex("CREATE INDEX ON %s(x) USING 'sai'");
        createIndex("CREATE INDEX ON %s(y) USING 'sai'");

        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, ck, v, m, k, x, y) VALUES (?, ?, {1, 2, 3}, {1: 'a', 2: 'b'}, {1: 1, 2: 2}, 1, 1)", i, i);
        flush();
    }

    @Test
    public void testSameSetColumnTwice()
    {
        assertReferencesReleased("SELECT * FROM %s WHERE v CONTAINS 1 AND v CONTAINS 2", 10);
    }

    @Test
    public void testSameSetValueTwice()
    {
        assertReferencesReleased("SELECT * FROM %s WHERE v CONTAINS 1 AND v CONTAINS 1", 10);
    }

    @Test
    public void testSameMapEntriesColumnTwice()
    {
        assertReferencesReleased("SELECT * FROM %s WHERE m[1] = 'a' AND m[2] = 'b'", 10);
    }

    @Test
    public void testSameMapKeysColumnTwice()
    {
        assertReferencesReleased("SELECT * FROM %s WHERE k CONTAINS KEY 1 AND k CONTAINS KEY 2", 10);
    }

    @Test
    public void testSingleRestriction()
    {
        assertReferencesReleased("SELECT * FROM %s WHERE v CONTAINS 1", 10);
    }

    @Test
    public void testDifferentColumns()
    {
        assertReferencesReleased("SELECT * FROM %s WHERE x = 1 AND y = 1", 10);
    }

    @Test
    public void testDifferentCollectionColumns()
    {
        assertReferencesReleased("SELECT * FROM %s WHERE v CONTAINS 1 AND m[1] = 'a'", 10);
    }

    @Test
    public void testFailedTopKQuery() throws Throwable
    {
        assertFailedTopKQueryReleasesOnce("orderBy", "SELECT * FROM %s ORDER BY vec ANN OF [1.0, 1.0] LIMIT 3");
    }

    @Test
    public void testFailedHybridTopKQuery() throws Throwable
    {
        assertFailedTopKQueryReleasesOnce("orderResultsBy", "SELECT * FROM %s WHERE x = 1 ORDER BY vec ANN OF [1.0, 1.0] LIMIT 3");
    }

    @Test
    public void testRollbackReleaseFailure() throws Throwable
    {
        // Capture all live SSTableIndexes for the flushed multi-index table...
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<SSTableIndex> sstableIndexes = new ArrayList<>();
        for (Index index : cfs.indexManager.listIndexes())
            sstableIndexes.addAll(((StorageAttachedIndex) index).view().getIndexes());
        assertThat(sstableIndexes).hasSize(cfs.indexManager.listIndexes().size());

        // ...and inject a single false return on the third SSTableIndex.reference() call in QueryViewBuilder.build()...
        Injection failReference = Injections.newCustom("fail_sstable_index_reference")
                                            .add(newInvokePoint().onClass(SSTableIndex.class).onMethod("reference").atEntry())
                                            .add(newActionBuilder().conditions()
                                                                   .when(Expression.clazz(QueryViewBuilderReferenceTest.class).method("shouldFailReference").args())
                                                                   .actions()
                                                                   .doReturn(false))
                                            .build();

        // ...plus a single RuntimeException at exit of the first SSTableIndex.release() during rollback.
        Injection failRelease = Injections.newCustom("fail_sstable_index_release")
                                          .add(newInvokePoint().onClass(SSTableIndex.class).onMethod("release").atExit())
                                          .add(newActionBuilder().conditions()
                                                                 .when(Expression.clazz(QueryViewBuilderReferenceTest.class).method("shouldFailRelease").args())
                                                                 .actions()
                                                                 .doThrow(RuntimeException.class, quote("Injected release failure")))
                                          .build();

        REFERENCE_CALLS.set(0);
        RELEASE_CALLS.set(0);
        Injections.inject(failReference, failRelease);

        // run a 3-index query so 2 SSTableIndexes are referenced before the 3rd fails reference(),
        // entering the rollback loop where the 1st index's release() throws RuntimeException
        try
        {
            execute("SELECT * FROM %s WHERE x = 1 AND y = 1 AND v CONTAINS 1");
        }
        catch (ReadFailureException ignored)
        {
            // Expected on the buggy code when the RuntimeException escapes QueryViewBuilder.build()
        }
        finally
        {
            failReference.disable();
            failRelease.disable();
        }

        // drop the table and assert every SSTableIndex is released
        dropTable("DROP TABLE %s");

        for (SSTableIndex sstableIndex : sstableIndexes)
            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(sstableIndex.isReleased()).isTrue());
    }

    @SuppressWarnings("unused")
    public static boolean shouldFailReference()
    {
        return REFERENCE_CALLS.incrementAndGet() == 3;
    }

    @SuppressWarnings("unused")
    public static boolean shouldFailRelease()
    {
        return REFERENCE_CALLS.get() >= 3 && RELEASE_CALLS.incrementAndGet() == 1;
    }

    private void assertFailedTopKQueryReleasesOnce(String failingMethod, String query) throws Throwable
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, x int, vec vector<float, 2>)");
        createIndex("CREATE INDEX ON %s(x) USING 'sai'");
        createIndex("CREATE INDEX ON %s(vec) USING 'sai'");
        for (int i = 0; i < 10; i++)
            execute("INSERT INTO %s (pk, x, vec) VALUES (?, ?, ?)", i, i % 2, vector((float) i, (float) i + 1));
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<SSTableIndex> sstableIndexes = new ArrayList<>();
        for (Index index : cfs.indexManager.listIndexes())
            sstableIndexes.addAll(((StorageAttachedIndex) index).view().getIndexes());
        assertThat(sstableIndexes).hasSize(2);

        Injection failure = newFailureOnEntry("failing_" + failingMethod, V1SSTableIndex.class, failingMethod, RuntimeException.class);
        Injections.inject(failure);
        assertThatThrownBy(() -> execute(query)).isInstanceOf(ReadFailureException.class);
        failure.disable();

        for (SSTableIndex sstableIndex : sstableIndexes)
            assertThat(sstableIndex.isReleased()).isFalse();

        assertReferencesReleased(query, 3);
    }

    /**
     * Every {@link SSTableIndex} reference taken by {@link QueryViewBuilder} for a query must be released when the
     * query completes, even when multiple expressions select the same index (e.g. two restrictions on one column).
     * A leaked reference keeps the index, {@link SSTableReader}, and SSTable files themselves alive.
     */
    private void assertReferencesReleased(String query, int expectedRows)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        assertThat(sstables).hasSize(1);

        List<SSTableIndex> sstableIndexes = new ArrayList<>();
        for (Index index : cfs.indexManager.listIndexes())
            sstableIndexes.addAll(((StorageAttachedIndex) index).view().getIndexes());
        assertThat(sstableIndexes).hasSize(cfs.indexManager.listIndexes().size());

        assertRowCount(execute(query), expectedRows);

        dropTable("DROP TABLE %s");

        for (SSTableIndex sstableIndex : sstableIndexes)
            await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(sstableIndex.isReleased()).isTrue());

        File data = sstables.get(0).descriptor.fileFor(Components.DATA);
        await().atMost(5, TimeUnit.SECONDS).untilAsserted(() -> assertThat(data.exists()).as("%s deleted", data).isFalse());
    }
}