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
package org.apache.cassandra.service.paxos;

import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.statements.CQL3CasRequest;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher.RequestTime;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.db.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.db.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.service.paxos.PaxosState.MaybePromise.Outcome.PROMISE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Paxos v2 CAS ignores the ballot floor replicas report, so it retries with stale ballots until timeout.
 */
public class PaxosCasStaleBallotTest extends CQLTester
{
    private static Config.PaxosVariant previousVariant;

    @BeforeClass
    public static void setUp()
    {
        requireNetwork();
        previousVariant = Paxos.getPaxosVariant();
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
    }

    @AfterClass
    public static void restoreVariant()
    {
        if (previousVariant != null)
            Paxos.setPaxosVariant(previousVariant);
    }

    @Test
    public void casSucceedsAfterFutureReadPromise()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        executeNet("INSERT INTO %s (pk, v) VALUES (1, 1)");

        // A read promise ahead of our clock, as left by a SERIAL read from a fast-clock coordinator.
        // It is above the latest write, so later prepares get PERMIT_READ, not REJECT.
        // An hour of skew keeps the local clock from catching up before the client gives up.
        Ballot future = Ballot.atUnixMicrosWithLsb(FBUtilities.timestampMicros() + TimeUnit.HOURS.toMicros(1), 0, Ballot.Flag.GLOBAL);
        try (PaxosState state = PaxosState.get(Util.dk(1), currentTableMetadata()))
        {
            assertEquals(PROMISE, state.promiseIfNewer(future, false).outcome);
        }

        // CQL over the native protocol, so the statement goes through StorageProxy.cas -> Paxos.cas.
        assertRowsNet(executeNet("UPDATE %s SET v = 2 WHERE pk = 1 IF v = 1"), row(true));
    }

    @Test
    public void casSucceedsAfterProposalPreempted()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        TableMetadata table = currentTableMetadata();
        DecoratedKey key = Util.dk(1);
        Ballot future = Ballot.atUnixMicrosWithLsb(FBUtilities.timestampMicros() + TimeUnit.HOURS.toMicros(1), 0, Ballot.Flag.GLOBAL);
        try (PaxosState state = PaxosState.get(key, table))
        {
            var prepares = getCurrentColumnFamilyStore().metric.casPrepare.latency;
            var request = new CQL3CasRequest(table, key, table.regularAndStaticColumns(), true, false, RequestTime.forImmediateExecution())
            {
                private long preparesAtPreemption = -1;

                @Override
                public PartitionUpdate makeUpdates(FilteredPartition current, ClientState clientState, Ballot ballot)
                {
                    if (preparesAtPreemption < 0)
                    {
                        // Supersede the prepared ballot before the only replica accepts the proposal.
                        assertEquals(PROMISE, state.promiseIfNewer(future, false).outcome);
                        preparesAtPreemption = prepares.getCount();
                    }
                    return new RowUpdateBuilder(table, ballot.unixMicros(), 1).add("v", 2).buildUpdate();
                }
            };
            request.addNotExist(Clustering.EMPTY);
            Paxos.cas(key, request, SERIAL, QUORUM, ClientState.forInternalCalls(), request.requestTime(), 0);
            assertTrue(Commit.isAfter(state.currentSnapshot().committed.ballot, future));
            // A stale prepare can be retried inside begin(), so eventual success alone isn't enough.
            assertEquals("Preemption should require only one more prepare", 1, prepares.getCount() - request.preparesAtPreemption);
        }
        assertRows(execute("SELECT v FROM %s WHERE pk = 1"), row(2));
    }
}
