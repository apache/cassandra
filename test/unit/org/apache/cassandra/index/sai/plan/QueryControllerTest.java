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

import java.util.Arrays;
import java.util.Collections;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.SSTableIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.memory.MemtableIndexManager;
import org.apache.cassandra.index.sai.utils.IndexIdentifier;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.view.View;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadata;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class QueryControllerTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void shouldCloseRepairedIteratorsOnException() throws Exception
    {
        // Construct a QueryController with a non-strict ReadCommand and two expressions backed by repaired SSTables
        TableMetadata metadata = TableMetadata.builder("ks", "tbl").addPartitionKeyColumn("pk", Int32Type.instance).partitioner(Murmur3Partitioner.instance).build();

        ColumnFamilyStore cfs = mock(ColumnFamilyStore.class);
        when(cfs.getPartitioner()).thenReturn(Murmur3Partitioner.instance);
        when(cfs.getComparator()).thenReturn(metadata.comparator);
        when(cfs.metadata()).thenReturn(metadata);

        RowFilter nonStrictFilter = mock(RowFilter.class);
        when(nonStrictFilter.isStrict()).thenReturn(false);

        PartitionRangeReadCommand command = mock(PartitionRangeReadCommand.class);
        when(command.dataRange()).thenReturn(DataRange.allData(Murmur3Partitioner.instance));
        when(command.rowFilter()).thenReturn(nonStrictFilter);

        QueryContext queryContext = new QueryContext(command, 60_000L);
        QueryController controller = new QueryController(cfs, command, nonStrictFilter, queryContext);

        DecoratedKey key = Murmur3Partitioner.instance.decorateKey(Int32Type.instance.decompose(1));
        PrimaryKey primaryKey = controller.primaryKeyFactory().create(key);

        KeyRangeIterator firstRepairedIterator = spy(new KeyRangeIterator(primaryKey, primaryKey, 1)
        {
            @Override
            protected PrimaryKey computeNext()
            {
                return endOfData();
            }

            @Override
            protected void performSkipTo(PrimaryKey nextKey)
            {
            }
        });

        SSTableIndex firstRepairedIndex = mockRepairedSSTableIndex(key, "idx1");
        when(firstRepairedIndex.search(any(), any(), any())).thenReturn(Collections.singletonList(firstRepairedIterator));

        SSTableIndex secondRepairedIndex = mockRepairedSSTableIndex(key, "idx2");
        when(secondRepairedIndex.search(any(), any(), any())).thenThrow(new RuntimeException("injected search failure"));

        Expression firstExpr = mockExpression(firstRepairedIndex);
        Expression secondExpr = mockExpression(secondRepairedIndex);

        // Invoke getIndexQueryResults on a non-strict query where the second expression's search throws
        assertThatThrownBy(() -> controller.getIndexQueryResults(Arrays.asList(firstExpr, secondExpr))).isInstanceOf(RuntimeException.class).hasMessage("injected search failure");

        // The KeyRangeIterator created for the first expression's repaired SSTableIndex must be closed
        verify(firstRepairedIterator).close();
    }

    private static SSTableIndex mockRepairedSSTableIndex(DecoratedKey key, String indexName)
    {
        SSTableReader sstable = mock(SSTableReader.class);
        when(sstable.isRepaired()).thenReturn(true);
        when(sstable.getLast()).thenReturn(key);

        SSTableIndex index = mock(SSTableIndex.class);
        when(index.getSSTable()).thenReturn(sstable);
        when(index.reference()).thenReturn(true);
        when(index.getIndexIdentifier()).thenReturn(new IndexIdentifier("ks", "tbl", indexName));
        return index;
    }

    private static Expression mockExpression(SSTableIndex sstableIndex)
    {
        MemtableIndexManager memtableManager = mock(MemtableIndexManager.class);
        when(memtableManager.getLiveMemtableIndexesSnapshot()).thenReturn(Collections.emptyList());

        View view = mock(View.class);
        when(view.match(any())).thenReturn(Collections.singletonList(sstableIndex));

        StorageAttachedIndex index = mock(StorageAttachedIndex.class);
        when(index.memtableIndexManager()).thenReturn(memtableManager);
        when(index.view()).thenReturn(view);

        Expression expression = mock(Expression.class);
        when(expression.getIndexOperator()).thenReturn(Expression.IndexOperator.EQ);
        when(expression.getIndex()).thenReturn(index);
        return expression;
    }
}
