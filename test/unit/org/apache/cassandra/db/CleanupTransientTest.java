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
package org.apache.cassandra.db;

import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.CassandraTestBase;
import org.apache.cassandra.CassandraTestBase.PrepareServerNoRegister;
import org.apache.cassandra.CassandraTestBase.UseRandomPartitioner;
import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.dht.RandomPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.replication.MutationJournal;
import org.apache.cassandra.replication.MutationTrackingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

@PrepareServerNoRegister
@UseRandomPartitioner
public class CleanupTransientTest extends CassandraTestBase
{
    public static final int LOOPS = 200;
    public static final String KEYSPACE1 = "CleanupTest1";
    public static final String CF_INDEXED1 = "Indexed1";
    public static final String CF_STANDARD1 = "Standard1";

    public static final String KEYSPACE2 = "CleanupTestMultiDc";
    public static final String CF_INDEXED2 = "Indexed2";
    public static final String CF_STANDARD2 = "Standard2";

    public static final ByteBuffer COLUMN = ByteBufferUtil.bytes("birthdate");
    public static final ByteBuffer VALUE = ByteBuffer.allocate(8);
    static
    {
        VALUE.putLong(20101229);
        VALUE.flip();
    }

    @BeforeClass
    public static void setup() throws Exception
    {
        DatabaseDescriptor.setTransientReplicationEnabledUnsafe(true);
        final int RING_SIZE = 2;

        ArrayList<Token> endpointTokens = new ArrayList<>();
        ArrayList<Token> keyTokens = new ArrayList<>();
        // Specify node tokens. createInitialRing picks 5 and 15, which makes the transient range (5,15] so small
        // that it's very unlikely that an md5 hashed key ever will land in that range. Also the transient range
        // assertions below would also pass without testing anything.
        keyTokens.add(new RandomPartitioner.BigIntegerToken(BigInteger.ONE.shiftLeft(125)));
        keyTokens.add(new RandomPartitioner.BigIntegerToken(BigInteger.ONE.shiftLeft(126)));
        List<InetAddressAndPort> hosts = new ArrayList<>();
        List<UUID> hostIds = new ArrayList<>();

        endpointTokens.add(RandomPartitioner.MINIMUM);
        endpointTokens.add(RandomPartitioner.instance.midpoint(RandomPartitioner.MINIMUM, new RandomPartitioner.BigIntegerToken(RandomPartitioner.MAXIMUM)));

        Util.createInitialRing(endpointTokens, keyTokens, hosts, hostIds, RING_SIZE);

        // Add a second DC to ensure the that the local node in dc0 and its transient ranges must
        // not be affected by the replicas of dc1
        BigInteger unit = BigInteger.ONE.shiftLeft(124);
        for (int i = 0; i < 2; i++)
        {
            InetAddressAndPort dc1Node = InetAddressAndPort.getByName("127.0.1." + (i + 1));
            ClusterMetadataTestHelper.register(dc1Node, "dc1", "rack0");
            ClusterMetadataTestHelper.join(dc1Node, new RandomPartitioner.BigIntegerToken(unit.multiply(BigInteger.valueOf(3 + 2 * i))));
        }
        MutationJournal.start();
        MutationTrackingService.start();
        SchemaLoader.createKeyspace(KEYSPACE1,
                                    KeyspaceParams.ntsTracked("dc0", "2/1"),
                                    SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD1),
                                    SchemaLoader.compositeIndexCFMD(KEYSPACE1, CF_INDEXED1, true));
        SchemaLoader.createKeyspace(KEYSPACE2,
                                    KeyspaceParams.ntsTracked("dc0", "2/1", "dc1", "2/1"),
                                    SchemaLoader.standardCFMD(KEYSPACE2, CF_STANDARD2),
                                    SchemaLoader.compositeIndexCFMD(KEYSPACE2, CF_INDEXED2, true));
    }

    @Test
    public void testCleanup() throws Exception
    {
        doTestCleanup(KEYSPACE1, CF_STANDARD1, false);
    }

    @Test
    public void testCleanupMultiDc() throws Exception
    {
        doTestCleanup(KEYSPACE2, CF_STANDARD2, false);
    }

    @Test
    public void testCleanupWithIndex() throws Exception
    {
        doTestCleanup(KEYSPACE1, CF_INDEXED1, false);
    }

    @Test
    public void testCleanupWithIndexMultiDc() throws Exception
    {
        doTestCleanup(KEYSPACE2, CF_INDEXED2, false);
    }

    @Test
    public void testUserDefinedCleanup() throws Exception
    {
        doTestCleanup(KEYSPACE1, CF_STANDARD1, true);
    }

    @Test
    public void testUserDefinedCleanupMultiDc() throws Exception
    {
        doTestCleanup(KEYSPACE2, CF_STANDARD2, true);
    }

    @Test
    public void testUserDefinedCleanupWithIndex() throws Exception
    {
        doTestCleanup(KEYSPACE1, CF_INDEXED1, true);
    }

    @Test
    public void testUserDefinedCleanupWithIndexMultiDc() throws Exception
    {
        doTestCleanup(KEYSPACE2, CF_INDEXED2, true);
    }

    private void doTestCleanup(String ks, String cf, boolean isUserDefined) throws Exception
    {
        Keyspace keyspace = Keyspace.open(ks);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(cf);
        cfs.truncateBlocking();

        boolean indexed = cfs.indexManager.hasIndexes();

        // insert data and verify we get it back w/ range query
        fillCF(cfs, indexed ? "birthdate" : "val", LOOPS);

        // mark all sstables as unrepaired for the cfs
        setRepaired(cfs, ActiveRepairService.UNREPAIRED_SSTABLE);

        // record max timestamps of the sstables pre-cleanup
        List<Long> expectedMaxTimestamps = getMaxTimestampList(cfs);
        Set<SSTableReader> beforeUnrepairedCleanup = new HashSet<>(cfs.getLiveSSTables());

        assertEquals(LOOPS, Util.getAll(Util.cmd(cfs).build()).size());
        assertIndexCount(cfs, indexed, LOOPS);

        // with two tokens RF=2/1 and the sstable not repaired this should do nothing
        runCleanup(cfs, isUserDefined);

        // performCleanup should skip unrepaired sstables fully contained in owned ranges
        if (!isUserDefined)
            assertEquals(beforeUnrepairedCleanup, cfs.getLiveSSTables());

        // ensure max timestamp of the sstables are retained post-cleanup
        assert expectedMaxTimestamps.equals(getMaxTimestampList(cfs));

        // check data and index entries are still there
        assertEquals(LOOPS, Util.getAll(Util.cmd(cfs).build()).size());
        assertIndexCount(cfs, indexed, LOOPS);

        //Get an exact count of how many partitions are in the fully replicated range and should
        //be retained
        int fullCount = 0;
        RangesAtEndpoint localRanges = StorageService.instance.getLocalReplicas(keyspace.getName()).filter(Replica::isFull);
        for (FilteredPartition partition : Util.getAll(Util.cmd(cfs).build()))
        {
            Token token = partition.partitionKey().getToken();
            for (Replica r : localRanges)
            {
                if (r.range().contains(token))
                    fullCount++;
            }
        }

        assertTrue("expected some data in the transient range", fullCount < LOOPS);

        setRepaired(cfs, 1);

        // This should remove approximately 50% of the data, specifically whatever was transiently replicated
        runCleanup(cfs, isUserDefined);

        // ensure max timestamp of the sstables are retained post-cleanup
        assert expectedMaxTimestamps.equals(getMaxTimestampList(cfs));

        // check less data is there, all transient data should be gone since the table was repaired
        assertEquals(fullCount, Util.getAll(Util.cmd(cfs).build()).size());
        assertIndexCount(cfs, indexed, fullCount);

        // performCleanup should skip repaired sstables already fully contained in full ranges
        if (!isUserDefined)
        {
            Set<SSTableReader> afterRepairedCleanup = new HashSet<>(cfs.getLiveSSTables());
            runCleanup(cfs, false);
            assertEquals(afterRepairedCleanup, cfs.getLiveSSTables());
        }
    }

    private void runCleanup(ColumnFamilyStore cfs, boolean isUserDefined) throws Exception
    {
        if (isUserDefined)
        {
            for (SSTableReader sstable : cfs.getLiveSSTables())
                CompactionManager.instance.forceUserDefinedCleanup(sstable.getFilename());
        }
        else
        {
            CompactionManager.instance.performCleanup(cfs, 2);
        }
    }

    private void assertIndexCount(ColumnFamilyStore cfs, boolean indexed, int expected)
    {
        if (indexed)
            assertEquals(expected, Util.getAll(Util.cmd(cfs).filterOn("birthdate", Operator.EQ, VALUE).build()).size());
    }

    protected void fillCF(ColumnFamilyStore cfs, String colName, int rowsPerSSTable)
    {
        CompactionManager.instance.disableAutoCompaction();

        for (int i = 0; i < rowsPerSSTable; i++)
        {
            String key = String.valueOf(i);
            // create a row and update the birthdate value, test that the index query fetches the new version
            Mutation mutation = new RowUpdateBuilder(cfs.metadata(), System.currentTimeMillis(), ByteBufferUtil.bytes(key))
                                    .clustering(COLUMN)
                                    .add(colName, VALUE)
                                    .build();
            Keyspace.open(cfs.metadata().keyspace).applyForReplay(mutation);
        }

        Util.flush(cfs);
    }

    protected List<Long> getMaxTimestampList(ColumnFamilyStore cfs)
    {
        List<Long> list = new LinkedList<Long>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            list.add(sstable.getMaxTimestamp());
        return list;
    }

    protected void setRepaired(ColumnFamilyStore cfs, long repairedAt) throws Exception
    {
        for (SSTableReader sstable : cfs.getLiveSSTables())
            sstable.mutateRepairedAndReload(repairedAt, null);
    }
}
