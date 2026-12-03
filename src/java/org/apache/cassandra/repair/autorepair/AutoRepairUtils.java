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
package org.apache.cassandra.repair.autorepair;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.annotation.Nullable;

import com.clearspring.analytics.stream.cardinality.CardinalityMergeException;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.MoreObjects;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.ModificationStatement;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Splitter;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.CompactionMetadata;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.PartitionKeyUnion;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.EndpointsByRange;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.locator.MetaStrategy;
import org.apache.cassandra.locator.NetworkTopologyStrategy;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.metrics.AutoRepairMetricsManager;
import org.apache.cassandra.repair.autorepair.AutoRepairConfig.RepairType;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.serializers.SetSerializer;
import org.apache.cassandra.serializers.UUIDSerializer;
import org.apache.cassandra.service.AutoRepairService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.compatibility.TokenRingUtils;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeAddresses;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.Refs;

import static org.apache.cassandra.repair.autorepair.AutoRepairUtils.RepairTurn.MY_TURN;
import static org.apache.cassandra.repair.autorepair.AutoRepairUtils.RepairTurn.MY_TURN_DUE_TO_PRIORITY;
import static org.apache.cassandra.repair.autorepair.AutoRepairUtils.RepairTurn.MY_TURN_FORCE_REPAIR;
import static org.apache.cassandra.repair.autorepair.AutoRepairUtils.RepairTurn.NOT_MY_TURN;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;

/**
 * This class serves as a utility class for AutoRepair. It contains various helper APIs
 * to store/retrieve repair status, decide whose turn is next, etc.
 */
public class AutoRepairUtils
{
    private static final Logger logger = LoggerFactory.getLogger(AutoRepairUtils.class);

    @VisibleForTesting
    static final long WRITE_RETRY_INITIAL_BACKOFF_MS = TimeUnit.SECONDS.toMillis(1);
    @VisibleForTesting
    static final long WRITE_RETRY_MAX_BACKOFF_MS = TimeUnit.MINUTES.toMillis(1);
    // AutoRepair.sleepFunc does not wake on interrupt, so the backoff is slept in slices short enough that a drain
    // or shutdown is noticed promptly.
    @VisibleForTesting
    static final long WRITE_RETRY_SLEEP_SLICE_MS = TimeUnit.SECONDS.toMillis(1);
    // Bounded so a joining node is not held up indefinitely: the backoff between 8 attempts totals about 2 minutes.
    @VisibleForTesting
    static final int NEW_NODE_FORCE_REPAIR_MAX_ATTEMPTS = 8;

    static final String COL_REPAIR_TYPE = "repair_type";
    static final String COL_HOST_ID = "host_id";
    static final String COL_REPAIR_START_TS = "repair_start_ts";
    static final String COL_REPAIR_FINISH_TS = "repair_finish_ts";
    static final String COL_REPAIR_PRIORITY = "repair_priority";
    static final String COL_DELETE_HOSTS = "delete_hosts";  // this set stores the host ids which think the row should be deleted
    static final String COL_REPAIR_TURN = "repair_turn";  // this record the last repair turn. Normal turn or turn due to priority
    static final String COL_DELETE_HOSTS_UPDATE_TIME = "delete_hosts_update_time"; // the time when delete hosts are upated
    static final String COL_FORCE_REPAIR = "force_repair";  // if set to true, the node will do non-primary range rapair

    final static String SELECT_REPAIR_HISTORY = String.format(
    "SELECT * FROM %s.%s WHERE %s = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
    SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_TYPE);
    final static String SELECT_REPAIR_PRIORITY = String.format(
    "SELECT * FROM %s.%s WHERE %s = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
    SystemDistributedKeyspace.AUTO_REPAIR_PRIORITY, COL_REPAIR_TYPE);
    final static String DEL_REPAIR_PRIORITY = String.format(
    "DELETE %s[?] FROM %s.%s WHERE %s = ?", COL_REPAIR_PRIORITY, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
    SystemDistributedKeyspace.AUTO_REPAIR_PRIORITY, COL_REPAIR_TYPE);
    final static String ADD_PRIORITY_HOST = String.format(
    "UPDATE %s.%s SET %s = %s + ?  WHERE %s = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
    SystemDistributedKeyspace.AUTO_REPAIR_PRIORITY, COL_REPAIR_PRIORITY, COL_REPAIR_PRIORITY, COL_REPAIR_TYPE);

    final static String INSERT_NEW_REPAIR_HISTORY = String.format(
    "INSERT INTO %s.%s (%s, %s, %s, %s, %s, %s) values (?, ? ,?, ?, {}, ?) IF NOT EXISTS",
    SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_TYPE,
    COL_HOST_ID, COL_REPAIR_START_TS, COL_REPAIR_FINISH_TS, COL_DELETE_HOSTS, COL_DELETE_HOSTS_UPDATE_TIME);

    final static String ADD_HOST_ID_TO_DELETE_HOSTS = String.format(
    "UPDATE %s.%s SET %s = %s + ?, %s = ? WHERE %s = ? AND %s = ? IF EXISTS"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_DELETE_HOSTS,
    COL_DELETE_HOSTS, COL_DELETE_HOSTS_UPDATE_TIME, COL_REPAIR_TYPE, COL_HOST_ID);

    final static String DEL_AUTO_REPAIR_HISTORY = String.format(
    "DELETE FROM %s.%s WHERE %s = ? AND %s = ?"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_TYPE,
    COL_HOST_ID);

    final static String RECORD_START_REPAIR_HISTORY = String.format(
    "UPDATE %s.%s SET %s= ?, repair_turn = ? WHERE %s = ? AND %s = ?"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_START_TS,
    COL_REPAIR_TYPE, COL_HOST_ID);

    final static String RECORD_FINISH_REPAIR_HISTORY = String.format(
    "UPDATE %s.%s SET %s= ? WHERE %s = ? AND %s = ?"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_FINISH_TS,
    COL_REPAIR_TYPE, COL_HOST_ID);

    final static String RECORD_FINISH_FORCE_REPAIR_HISTORY = String.format(
    "UPDATE %s.%s SET %s= ?, %s=false WHERE %s = ? AND %s = ?"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_FINISH_TS,
    COL_FORCE_REPAIR, COL_REPAIR_TYPE, COL_HOST_ID);

    final static String CLEAR_DELETE_HOSTS = String.format(
    "UPDATE %s.%s SET %s= {} WHERE %s = ? AND %s = ?"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_DELETE_HOSTS,
    COL_REPAIR_TYPE, COL_HOST_ID);

    final static String SET_FORCE_REPAIR = String.format(
    "UPDATE %s.%s SET %s=true  WHERE %s = ? AND %s = ?"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_FORCE_REPAIR,
    COL_REPAIR_TYPE, COL_HOST_ID);

    // Used to abandon a failed force repair: rewinds repair_start_ts (so the record is no longer "ongoing")
    // and clears force_repair, in a single row update. repair_finish_ts is left untouched.
    final static String RESET_FORCE_REPAIR = String.format(
    "UPDATE %s.%s SET %s = ?, %s = false WHERE %s = ? AND %s = ?"
    , SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_START_TS,
    COL_FORCE_REPAIR, COL_REPAIR_TYPE, COL_HOST_ID);

    final static String SELECT_LAST_REPAIR_TIME_FOR_NODE = String.format(
    "SELECT %s FROM %s.%s WHERE %s = ? AND %s = ?", COL_REPAIR_FINISH_TS, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
    SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_TYPE, COL_HOST_ID);

    final static String SELECT_LAST_REPAIR_START_TIME_FOR_NODE = String.format(
    "SELECT %s FROM %s.%s WHERE %s = ? AND %s = ?", COL_REPAIR_START_TS, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
    SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_TYPE, COL_HOST_ID);

    final static String SELECT_FORCE_REPAIR_FOR_NODE = String.format(
    "SELECT %s FROM %s.%s WHERE %s = ? AND %s = ?", COL_FORCE_REPAIR, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
    SystemDistributedKeyspace.AUTO_REPAIR_HISTORY, COL_REPAIR_TYPE, COL_HOST_ID);

    static ModificationStatement delStatementRepairHistory;
    static SelectStatement selectStatementRepairHistory;
    static ModificationStatement delStatementPriorityStatus;
    static SelectStatement selectStatementRepairPriority;
    static SelectStatement selectLastRepairTimeForNode;
    static SelectStatement selectLastRepairStartTimeForNode;
    static SelectStatement selectForceRepairForNode;
    static ModificationStatement addPriorityHost;
    static ModificationStatement insertNewRepairHistoryStatement;
    static ModificationStatement recordStartRepairHistoryStatement;
    static ModificationStatement recordFinishRepairHistoryStatement;
    static ModificationStatement recordFinishForceRepairHistoryStatement;
    static ModificationStatement addHostIDToDeleteHostsStatement;
    static ModificationStatement clearDeleteHostsStatement;
    static ModificationStatement setForceRepairStatement;
    static ModificationStatement resetForceRepairStatement;
    static ConsistencyLevel internalQueryCL;

    public enum RepairTurn
    {
        MY_TURN,
        NOT_MY_TURN,
        MY_TURN_DUE_TO_PRIORITY,
        MY_TURN_FORCE_REPAIR
    }

    public static void setup()
    {
        selectStatementRepairHistory = (SelectStatement) QueryProcessor.getStatement(SELECT_REPAIR_HISTORY, ClientState
                                                                                                            .forInternalCalls());
        selectStatementRepairPriority = (SelectStatement) QueryProcessor.getStatement(SELECT_REPAIR_PRIORITY, ClientState
                                                                                                              .forInternalCalls());
        selectLastRepairTimeForNode = (SelectStatement) QueryProcessor.getStatement(SELECT_LAST_REPAIR_TIME_FOR_NODE, ClientState
                                                                                                                      .forInternalCalls());
        selectLastRepairStartTimeForNode = (SelectStatement) QueryProcessor.getStatement(SELECT_LAST_REPAIR_START_TIME_FOR_NODE, ClientState
                                                                                                                                 .forInternalCalls());
        selectForceRepairForNode = (SelectStatement) QueryProcessor.getStatement(SELECT_FORCE_REPAIR_FOR_NODE, ClientState
                                                                                                               .forInternalCalls());
        delStatementPriorityStatus = (ModificationStatement) QueryProcessor.getStatement(DEL_REPAIR_PRIORITY, ClientState
                                                                                                              .forInternalCalls());
        addPriorityHost = (ModificationStatement) QueryProcessor.getStatement(ADD_PRIORITY_HOST, ClientState
                                                                                                 .forInternalCalls());
        insertNewRepairHistoryStatement = (ModificationStatement) QueryProcessor.getStatement(INSERT_NEW_REPAIR_HISTORY, ClientState
                                                                                                                         .forInternalCalls());
        recordStartRepairHistoryStatement = (ModificationStatement) QueryProcessor.getStatement(RECORD_START_REPAIR_HISTORY, ClientState
                                                                                                                             .forInternalCalls());
        recordFinishRepairHistoryStatement = (ModificationStatement) QueryProcessor.getStatement(RECORD_FINISH_REPAIR_HISTORY, ClientState
                                                                                                                               .forInternalCalls());
        recordFinishForceRepairHistoryStatement = (ModificationStatement) QueryProcessor.getStatement(RECORD_FINISH_FORCE_REPAIR_HISTORY, ClientState
                                                                                                                                         .forInternalCalls());
        addHostIDToDeleteHostsStatement = (ModificationStatement) QueryProcessor.getStatement(ADD_HOST_ID_TO_DELETE_HOSTS, ClientState
                                                                                                                           .forInternalCalls());
        setForceRepairStatement = (ModificationStatement) QueryProcessor.getStatement(SET_FORCE_REPAIR, ClientState
                                                                                                        .forInternalCalls());
        resetForceRepairStatement = (ModificationStatement) QueryProcessor.getStatement(RESET_FORCE_REPAIR, ClientState
                                                                                                            .forInternalCalls());
        clearDeleteHostsStatement = (ModificationStatement) QueryProcessor.getStatement(CLEAR_DELETE_HOSTS, ClientState
                                                                                                            .forInternalCalls());
        delStatementRepairHistory = (ModificationStatement) QueryProcessor.getStatement(DEL_AUTO_REPAIR_HISTORY, ClientState
                                                                                                                 .forInternalCalls());
        Keyspace autoRepairKS = Schema.instance.getKeyspaceInstance(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME);
        internalQueryCL = autoRepairKS.getReplicationStrategy().getClass() == NetworkTopologyStrategy.class ?
                          ConsistencyLevel.LOCAL_QUORUM : ConsistencyLevel.ONE;
    }

    /**
     * Migrates auto_repair_history and auto_repair_priority entries from the pre-upgrade
     * host ID to the post-upgrade host ID (NodeId-derived UUID).
     * No-op if the node was not upgraded or migration already happened.
     * Called once during AutoRepair.setup(), before repair scheduling begins.
     */
    public static void migrateAutoRepairHistoryForUpgrade()
    {
        try
        {
            Directory directory = ClusterMetadata.current().directory;
            NodeId myNodeId = directory.peerId(FBUtilities.getBroadcastAddressAndPort());
            if (myNodeId == null)
                return;

            UUID oldHostId = directory.hostId(myNodeId);
            UUID newHostId = myNodeId.toUUID();

            if (oldHostId.equals(newHostId))
            {
                logger.debug("No host ID migration needed — old and new IDs are identical ({})", newHostId);
                return;
            }

            logger.info("Migrating auto-repair history from pre-upgrade host ID {} to new host ID {}", oldHostId, newHostId);

            for (RepairType repairType : RepairType.values())
            {
                // Migrate auto_repair_history using the same distributed read/write path as AutoRepair
                List<AutoRepairHistory> histories = getAutoRepairHistory(repairType);
                if (histories != null)
                {
                    for (AutoRepairHistory entry : histories)
                    {
                        if (entry.hostId.equals(oldHostId))
                        {
                            // Insert new entry with the post-upgrade host ID, preserving timestamps
                            insertNewRepairHistory(repairType, newHostId, entry.lastRepairStartTime, entry.lastRepairFinishTime);
                            // Update start timestamp and repair turn to match the original entry
                            if (entry.repairTurn != null)
                                updateStartAutoRepairHistory(repairType, newHostId, entry.lastRepairStartTime, RepairTurn.valueOf(entry.repairTurn));
                            // Delete the old entry
                            deleteAutoRepairHistory(repairType, oldHostId);
                            logger.info("Migrated auto_repair_history for repair type {} from {} to {}", repairType, oldHostId, newHostId);
                            break;
                        }
                    }
                }

                // Migrate auto_repair_priority
                Set<UUID> priorityIds = getPriorityHostIds(repairType);
                if (priorityIds.contains(oldHostId))
                {
                    removePriorityStatus(repairType, oldHostId);
                    SetSerializer<UUID> serializer = SetSerializer.getInstance(UUIDSerializer.instance, UTF8Type.instance.comparatorSet);
                    addPriorityHost.execute(QueryState.forInternalCalls(),
                                           QueryOptions.forInternalCalls(internalQueryCL,
                                                                         Lists.newArrayList(serializer.serialize(Collections.singleton(newHostId)),
                                                                                            ByteBufferUtil.bytes(repairType.toString()))),
                                           Dispatcher.RequestTime.forImmediateExecution());
                    logger.info("Migrated auto_repair_priority for repair type {} from {} to {}", repairType, oldHostId, newHostId);
                }
            }
        }
        catch (Exception e)
        {
            logger.error("Failed to migrate auto-repair history for upgrade", e);
        }
    }

    public static class AutoRepairHistory
    {
        UUID hostId;
        String repairTurn;
        long lastRepairStartTime;
        long lastRepairFinishTime;
        Set<UUID> deleteHosts;
        long deleteHostsUpdateTime;
        boolean forceRepair;

        public AutoRepairHistory(UUID hostId, String repairTurn, long lastRepairStartTime, long lastRepairFinishTime,
                                 Set<UUID> deleteHosts, long deleteHostsUpateTime, boolean forceRepair)
        {
            this.hostId = hostId;
            this.repairTurn = repairTurn;
            this.lastRepairStartTime = lastRepairStartTime;
            this.lastRepairFinishTime = lastRepairFinishTime;
            this.deleteHosts = deleteHosts;
            if (this.deleteHosts == null)
            {
                this.deleteHosts = new HashSet<>();
            }
            this.deleteHostsUpdateTime = deleteHostsUpateTime;
            this.forceRepair = forceRepair;
        }

        public String toString()
        {
            return MoreObjects.toStringHelper(this).
                              add("hostId", hostId).
                              add("repairTurn", repairTurn).
                              add("lastRepairStartTime", lastRepairStartTime).
                              add("lastRepairFinishTime", lastRepairFinishTime).
                              add("deleteHosts", deleteHosts).
                              toString();
        }

        public boolean isRepairRunning()
        {
            // if a repair history record has start time laster than finish time, it means the repair is running
            return lastRepairStartTime > lastRepairFinishTime;
        }

        public long getLastRepairFinishTime()
        {
            return lastRepairFinishTime;
        }
    }

    public static class CurrentRepairStatus
    {
        public Set<UUID> hostIdsWithOnGoingRepair;  // hosts that is running repair
        public Set<UUID> hostIdsWithOnGoingForceRepair; // hosts that is running repair because of force repair
        Set<UUID> priority;
        public AutoRepairHistory myRepairHistory;
        List<AutoRepairHistory> historiesWithoutOnGoingRepair;  // hosts that is NOT running repair

        public CurrentRepairStatus(List<AutoRepairHistory> repairHistories, Set<UUID> priority, UUID myId)
        {
            hostIdsWithOnGoingRepair = new HashSet<>();
            hostIdsWithOnGoingForceRepair = new HashSet<>();
            historiesWithoutOnGoingRepair = new ArrayList<>();

            for (AutoRepairHistory history : repairHistories)
            {
                if (history.isRepairRunning())
                {
                    if (history.forceRepair)
                    {
                        hostIdsWithOnGoingForceRepair.add(history.hostId);
                    }
                    else
                    {
                        hostIdsWithOnGoingRepair.add(history.hostId);
                    }
                }
                else
                {
                    historiesWithoutOnGoingRepair.add(history);
                }
                if (history.hostId.equals(myId))
                {
                    myRepairHistory = history;
                }
            }
            this.priority = priority;
        }

        public Set<UUID> getAllHostsWithOngoingRepair()
        {
            return Sets.union(hostIdsWithOnGoingRepair, hostIdsWithOnGoingForceRepair);
        }

        public String toString()
        {
            return MoreObjects.toStringHelper(this).
                              add("hostIdsWithOnGoingRepair", hostIdsWithOnGoingRepair).
                              add("hostIdsWithOnGoingForceRepair", hostIdsWithOnGoingForceRepair).
                              add("historiesWithoutOnGoingRepair", historiesWithoutOnGoingRepair).
                              add("priority", priority).
                              add("myRepairHistory", myRepairHistory).
                              toString();
        }
    }

    @VisibleForTesting
    public static List<AutoRepairHistory> getAutoRepairHistory(RepairType repairType)
    {
        UntypedResultSet repairHistoryResult;

        ResultMessage.Rows repairStatusRows = selectStatementRepairHistory.execute(QueryState.forInternalCalls(),
                                                                                   QueryOptions.forInternalCalls(internalQueryCL, Lists.newArrayList(ByteBufferUtil.bytes(repairType.toString()))), Dispatcher.RequestTime.forImmediateExecution());
        repairHistoryResult = UntypedResultSet.create(repairStatusRows.result);

        List<AutoRepairHistory> repairHistories = new ArrayList<>();
        if (!repairHistoryResult.isEmpty())
        {
            for (UntypedResultSet.Row row : repairHistoryResult)
            {
                UUID hostId = row.getUUID(COL_HOST_ID);
                String repairTurn = null;
                if (row.has(COL_REPAIR_TURN))
                    repairTurn = row.getString(COL_REPAIR_TURN);
                long lastRepairStartTime = row.getLong(COL_REPAIR_START_TS, 0);
                long lastRepairFinishTime = row.getLong(COL_REPAIR_FINISH_TS, 0);
                Set<UUID> deleteHosts = row.getSet(COL_DELETE_HOSTS, UUIDType.instance);
                long deleteHostsUpdateTime = row.getLong(COL_DELETE_HOSTS_UPDATE_TIME, 0);
                boolean forceRepair = row.has(COL_FORCE_REPAIR) && row.getBoolean(COL_FORCE_REPAIR);
                repairHistories.add(new AutoRepairHistory(hostId, repairTurn, lastRepairStartTime, lastRepairFinishTime,
                                                          deleteHosts, deleteHostsUpdateTime, forceRepair));
            }
            return repairHistories;
        }
        logger.info("No repair history found");
        return null;
    }

    // A host may add itself in delete hosts for some other hosts due to restart or some temp gossip issue. If a node's record
    // delete_hosts is not growing for more than 2 hours, we consider it as a normal node so we clear the delete_hosts for that node
    public static void clearDeleteHosts(RepairType repairType, UUID hostId)
    {
        clearDeleteHostsStatement.execute(QueryState.forInternalCalls(),
                                          QueryOptions.forInternalCalls(internalQueryCL,
                                                                        Lists.newArrayList(ByteBufferUtil.bytes(repairType.toString()),
                                                                                           ByteBufferUtil.bytes(hostId))), Dispatcher.RequestTime.forImmediateExecution());
    }

    public static void setForceRepairNewNode(RepairType repairType)
    {
        // this function will be called when a node bootstrap finished
        UUID hostId = StorageService.instance.getHostIdForEndpoint(FBUtilities.getBroadcastAddressAndPort());
        long timestamp = currentTimeMillis();
        try
        {
            retryOnRequestFailure("Marking new node " + hostId + " for forced " + repairType + " repair",
                                  NEW_NODE_FORCE_REPAIR_MAX_ATTEMPTS,
                                  () -> true,
                                  () -> {
                                      // insert the data first
                                      insertNewRepairHistoryOrThrow(repairType, hostId, timestamp, timestamp);
                                      setForceRepair(repairType, hostId);
                                  });
        }
        catch (RequestExecutionException e)
        {
            logger.error("Could not mark new node {} for forced {} repair after {} attempts; it will only be " +
                         "repaired on its regular turn. Run 'nodetool setautorepairconfig forcerepair_hosts " +
                         "<this node> -t {}' to force it.",
                         hostId, repairType, NEW_NODE_FORCE_REPAIR_MAX_ATTEMPTS, repairType, e);
        }
    }

    /**
     * Same as {@link #retryOnRequestFailure} with no attempt limit: retries until the write succeeds, auto-repair
     * for {@code repairType} is disabled at runtime, or the node starts draining or shutting down, then rethrows
     * the last failure.
     * <p>
     * Stopping on shutdown does not lose the write for good: after a restart the node still appears as repairing in
     * the history table, so {@link #myTurnToRunRepair} resumes it and the write is reissued when that repair finishes.
     */
    static void retryWhileAutoRepairEnabled(RepairType repairType, String description, Runnable write)
    {
        // Drain sets StorageService's flag first, before it shuts down messaging; AutoRepair's own flag is only set
        // later in drain, but also covers AutoRepair being shut down on its own.
        retryOnRequestFailure(description, Integer.MAX_VALUE,
                              () -> !StorageService.instance.isShutdown() &&
                                    !AutoRepair.instance.isShutDown &&
                                    AutoRepairService.instance.getAutoRepairConfig().isAutoRepairEnabled(repairType),
                              write);
    }

    /**
     * Runs {@code write}, retrying request failures (timeouts, unavailability, CAS contention) with exponential
     * backoff for up to {@code maxAttempts} attempts, or until {@code keepRetrying} returns false, then rethrows
     * the last failure. Other exceptions propagate immediately, and an interrupted thread stops retrying.
     * {@code keepRetrying} and the interrupt flag are checked before each retry and at least every
     * {@link #WRITE_RETRY_SLEEP_SLICE_MS} during the backoff.
     * <p>
     * Only use for idempotent writes: a timed-out write may still have been applied.
     */
    @VisibleForTesting
    static void retryOnRequestFailure(String description, int maxAttempts, BooleanSupplier keepRetrying, Runnable write)
    {
        long backoffMs = WRITE_RETRY_INITIAL_BACKOFF_MS;
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                write.run();
                if (attempt > 1)
                    logger.info("{} succeeded after {} attempts", description, attempt);
                return;
            }
            catch (RequestExecutionException e)
            {
                if (attempt >= maxAttempts)
                    throw e;
                if (shouldStopRetrying(keepRetrying))
                {
                    logger.warn("{} failed on attempt {}; giving up since auto-repair was disabled, the node is " +
                                "shutting down, or the thread was interrupted", description, attempt);
                    throw e;
                }
                logger.warn("{} failed on attempt {}, retrying in {} ms: {}",
                            description, attempt, backoffMs, e.toString());
                if (!sleepUnlessStopped(backoffMs, keepRetrying))
                {
                    logger.warn("{} giving up during backoff after {} attempts since auto-repair was disabled, " +
                                "the node is shutting down, or the thread was interrupted", description, attempt);
                    throw e;
                }
                backoffMs = Math.min(backoffMs * 2, WRITE_RETRY_MAX_BACKOFF_MS);
            }
        }
    }

    private static boolean shouldStopRetrying(BooleanSupplier keepRetrying)
    {
        return Thread.currentThread().isInterrupted() || !keepRetrying.getAsBoolean();
    }

    /**
     * @return false if retrying should stop, checked after each slice of at most {@link #WRITE_RETRY_SLEEP_SLICE_MS}
     */
    private static boolean sleepUnlessStopped(long durationMs, BooleanSupplier keepRetrying)
    {
        long remainingMs = durationMs;
        while (remainingMs > 0)
        {
            long sliceMs = Math.min(remainingMs, WRITE_RETRY_SLEEP_SLICE_MS);
            AutoRepair.sleepFunc.accept(sliceMs, TimeUnit.MILLISECONDS);
            remainingMs -= sliceMs;
            if (shouldStopRetrying(keepRetrying))
                return false;
        }
        return true;
    }

    public static void setForceRepair(RepairType repairType, Set<InetAddressAndPort> hosts)
    {
        // this function is used by nodetool
        for (InetAddressAndPort host : hosts)
        {
            UUID hostId = StorageService.instance.getHostIdForEndpoint(host);
            setForceRepair(repairType, hostId);
        }
    }

    public static void setForceRepair(RepairType repairType, UUID hostId)
    {
        setForceRepairStatement.execute(QueryState.forInternalCalls(),
                                        QueryOptions.forInternalCalls(internalQueryCL,
                                                                      Lists.newArrayList(ByteBufferUtil.bytes(repairType.toString()),
                                                                                         ByteBufferUtil.bytes(hostId))),
                                        Dispatcher.RequestTime.forImmediateExecution());

        logger.info("Set force repair repair type: {}, node: {}", repairType, hostId);
    }

    /**
     * Abandon a failed force repair for the given node: clears the force repair flag and rewinds
     * {@code repair_start_ts} to the existing {@code repair_finish_ts}, so the record is no longer considered
     * ongoing. {@code repair_finish_ts} is not modified, so the failed run is not recorded as a successful repair.
     *
     * @param repairType the repair type
     * @param hostId the host id whose failed force repair should be reset
     */
    public static void resetForcedRepair(RepairType repairType, UUID hostId)
    {
        long lastFinishTime = getLastRepairFinishTimeForNode(repairType, hostId);
        resetForceRepairStatement.execute(QueryState.forInternalCalls(),
                                          QueryOptions.forInternalCalls(internalQueryCL,
                                                                        Lists.newArrayList(ByteBufferUtil.bytes(lastFinishTime),
                                                                                           ByteBufferUtil.bytes(repairType.toString()),
                                                                                           ByteBufferUtil.bytes(hostId))),
                                          Dispatcher.RequestTime.forImmediateExecution());

        logger.info("Reset failed force repair repair type: {}, node: {}", repairType, hostId);
    }

    /**
     * Check if force repair is set for the given node.
     *
     * @param repairType the repair type to check
     * @param hostId the host id to check
     * @return true if force repair is set for this node
     */
    public static boolean isForceRepairSetForNode(RepairType repairType, UUID hostId)
    {
        ResultMessage.Rows rows = selectForceRepairForNode.execute(QueryState.forInternalCalls(),
                                                                   QueryOptions.forInternalCalls(internalQueryCL,
                                                                                                 Lists.newArrayList(
                                                                                                 ByteBufferUtil.bytes(repairType.toString()),
                                                                                                 ByteBufferUtil.bytes(hostId))),
                                                                   Dispatcher.RequestTime.forImmediateExecution());
        UntypedResultSet result = UntypedResultSet.create(rows.result);
        if (result.isEmpty())
            return false;

        UntypedResultSet.Row one = result.one();
        return one.has(COL_FORCE_REPAIR) && one.getBoolean(COL_FORCE_REPAIR);
    }

    public static long getLastRepairFinishTimeForNode(RepairType repairType, UUID hostId)
    {
        ResultMessage.Rows rows = selectLastRepairTimeForNode.execute(QueryState.forInternalCalls(),
                                                                      QueryOptions.forInternalCalls(internalQueryCL,
                                                                                                    Lists.newArrayList(
                                                                                                    ByteBufferUtil.bytes(repairType.toString()),
                                                                                                    ByteBufferUtil.bytes(hostId))),
                                                                      Dispatcher.RequestTime.forImmediateExecution());
        UntypedResultSet repairTime = UntypedResultSet.create(rows.result);
        if (repairTime.isEmpty())
        {
            return 0;
        }
        UntypedResultSet.Row one = repairTime.one();
        return one.has(COL_REPAIR_FINISH_TS) ? one.getLong(COL_REPAIR_FINISH_TS) : 0;
    }

    public static long getLastRepairStartTimeForNode(RepairType repairType, UUID hostId)
    {
        ResultMessage.Rows rows = selectLastRepairStartTimeForNode.execute(QueryState.forInternalCalls(),
                                                                           QueryOptions.forInternalCalls(internalQueryCL,
                                                                                                         Lists.newArrayList(
                                                                                                         ByteBufferUtil.bytes(repairType.toString()),
                                                                                                         ByteBufferUtil.bytes(hostId))),
                                                                           Dispatcher.RequestTime.forImmediateExecution());
        UntypedResultSet repairTime = UntypedResultSet.create(rows.result);
        if (repairTime.isEmpty())
        {
            return 0;
        }
        return repairTime.one().getLong(COL_REPAIR_START_TS);
    }

    @VisibleForTesting
    public static CurrentRepairStatus getCurrentRepairStatus(RepairType repairType, List<AutoRepairHistory> autoRepairHistories, UUID myId)
    {
        if (autoRepairHistories != null)
        {
            return new CurrentRepairStatus(autoRepairHistories, getPriorityHostIds(repairType), myId);
        }
        return null;
    }

    /**
     * Checks whether the cluster has multiple major versions
     * @return
     *  true if more than one major versions are detected
     *  false if only one major version is detected
     *
     */
    public static boolean hasMultipleLiveMajorVersions()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        int maxMajorVersion = ClusterMetadata.current().directory.clusterMaxVersion.cassandraVersion.major;
        int minMajorVersion = ClusterMetadata.current().directory.clusterMinVersion.cassandraVersion.major;
        return maxMajorVersion != minMajorVersion;
    }

    @VisibleForTesting
    protected static TreeSet<UUID> getHostIdsInCurrentRing(RepairType repairType, Collection<NodeAddresses> allNodesInRing)
    {
        TreeSet<UUID> hostIdsInCurrentRing = new TreeSet<>();
        for (NodeAddresses node : allNodesInRing)
        {
            String nodeDC = DatabaseDescriptor.getLocator().location(node.broadcastAddress).datacenter;
            if (AutoRepairService.instance.getAutoRepairConfig().getIgnoreDCs(repairType).contains(nodeDC))
            {
                logger.info("Ignore node {} because its datacenter is {}", node, nodeDC);
                continue;
            }
            /*
             * Check if endpoint state exists in gossip or not. If it
             * does not then this maybe a ghost node so ignore it
             */
            if (Gossiper.instance.isAlive(node.broadcastAddress))
            {
                UUID hostId = StorageService.instance.getHostIdForEndpoint(node.broadcastAddress);
                hostIdsInCurrentRing.add(hostId);
            }
            else
            {
                logger.warn("Node is not present in Gossip cache node {}, node data center {}", node, nodeDC);
            }
        }
        return hostIdsInCurrentRing;
    }

    public static TreeSet<UUID> getHostIdsInCurrentRing(RepairType repairType)
    {
        Collection<NodeAddresses> allNodesInRing = ClusterMetadata.current().directory.addresses.values();
        return getHostIdsInCurrentRing(repairType, allNodesInRing);
    }

    // This function will return the host ID for the node which has not been repaired for longest time
    public static AutoRepairHistory getHostWithLongestUnrepairTime(RepairType repairType)
    {
        List<AutoRepairHistory> autoRepairHistories = getAutoRepairHistory(repairType);
        return getHostWithLongestUnrepairTime(autoRepairHistories);
    }

    /**
     * Convenience method to resolve the broadcast address of a host id from {@link ClusterMetadata}
     *
     * @return broadcast address if it exists in CMS, otherwise null.
     */
    @Nullable
    private static InetAddressAndPort getBroadcastAddress(UUID hostId)
    {
        Directory directory = ClusterMetadata.current().directory;

        NodeId nodeId = directory.nodeIdFromHostId(hostId);
        if (nodeId != null)
        {
            NodeAddresses nodeAddresses = directory.getNodeAddresses(nodeId);
            if (nodeAddresses != null)
            {
                return nodeAddresses.broadcastAddress;
            }
        }
        return null;
    }

    /**
     * @return Map of broadcast address to host id, if a broadcast address cannot be found for a host, it is
     * not included in the map.
     */
    private static Map<InetAddressAndPort, UUID> getBroadcastAddressToHostIdMap(Set<UUID> hosts)
    {
        // Get a mapping of endpoint : host id
        Map<InetAddressAndPort, UUID> broadcastAddressMap = new HashMap<>(hosts.size());
        for (UUID hostId : hosts)
        {
            InetAddressAndPort broadcastAddress = getBroadcastAddress(hostId);
            if (broadcastAddress == null)
            {
                logger.warn("Could not resolve broadcast address from host id {} in ClusterMetadata can't accurately " +
                            "determine if this node is a replica of the local node.", hostId);
            }
            else
            {
                broadcastAddressMap.put(broadcastAddress, hostId);
            }
        }
        return broadcastAddressMap;
    }

    /**
     * @return Mapping of unique replication strategy to keyspaces using that strategy that we care about repairing.
     */
    private static Map<AbstractReplicationStrategy, List<String>> getReplicationStrategies()
    {
        // Collect all unique replication strategies among all keyspaces.
        Map<AbstractReplicationStrategy, List<String>> replicationStrategies = new HashMap<>();
        for (Keyspace keyspace : Keyspace.all())
        {
            if (AutoRepairUtils.shouldConsiderKeyspace(keyspace))
            {
                replicationStrategies.computeIfAbsent(keyspace.getReplicationStrategy(), k -> new ArrayList<>())
                                     .add(keyspace.getName());
            }
        }
        return replicationStrategies;
    }

    /**
     * Collects all hosts being repaired among all active repair schedules and their schedule if
     * {@link AutoRepairConfig#getAllowParallelReplicaRepairAcrossSchedules(RepairType)} is true for this repairType.
     * Accepts the currently evaluated repairType's schedule as an optimization to avoid grabbing its repair status an
     * additional time.
     *
     * @param myRepairType   The repair type schedule being evaluated.
     * @param myRepairStatus The repair status for that repair type.
     * @return All hosts among active schedules currently being repaired.
     */
    private static Map<UUID, RepairType> getHostsBeingRepaired(RepairType myRepairType, CurrentRepairStatus myRepairStatus)
    {
        AutoRepairConfig config = AutoRepairService.instance.getAutoRepairConfig();

        Map<UUID, RepairType> hostsBeingRepaired = myRepairStatus.getAllHostsWithOngoingRepair().stream()
                                                                 .collect(Collectors.toMap((h) -> h, (v) -> myRepairType));

        // If we don't allow repairing across schedules, iterate over other enabled schedules and include hosts
        // actively being repaired.
        if (!config.getAllowParallelReplicaRepairAcrossSchedules(myRepairType))
        {
            for (RepairType repairType : RepairType.values())
            {
                if (myRepairType == repairType)
                    continue;

                if (config.isAutoRepairEnabled(repairType))
                {
                    CurrentRepairStatus repairStatus = getCurrentRepairStatus(repairType, getAutoRepairHistory(repairType), null);
                    if (repairStatus != null)
                    {
                        for (UUID hostId : repairStatus.getAllHostsWithOngoingRepair())
                        {
                            hostsBeingRepaired.putIfAbsent(hostId, repairType);
                        }
                    }
                }
            }
        }
        return hostsBeingRepaired;
    }

    /**
     * Identifies the most eligible host to repair for nodes preceding or equal to this nodes' lastRepairFinishTime.
     * The criteria for this is to find the node with the oldest last repair finish time of which none of its replicas
     * are currently under repair.
     *
     * @return The most eligible host to repair or null if no candidates before and including this nodes' current repair status.
     */
    @VisibleForTesting
    public static AutoRepairHistory getMostEligibleHostToRepair(RepairType repairType, CurrentRepairStatus currentRepairStatus, UUID myId)
    {
        // 0. If this repairType allows parallel replica repair, short circuit and return the host with the longest unrepair time
        AutoRepairConfig config = AutoRepairService.instance.getAutoRepairConfig();
        if (config.getAllowParallelReplicaRepair(repairType))
        {
            return getHostWithLongestUnrepairTime(currentRepairStatus.historiesWithoutOnGoingRepair);
        }

        // 1. Sort repair histories from oldest completed to newest
        Stream<AutoRepairHistory> finishedRepairHistories = currentRepairStatus.historiesWithoutOnGoingRepair
                                                            .stream()
                                                            .sorted(Comparator.comparingLong(h -> h.lastRepairFinishTime));

        // 2. Optimization: Truncate repair histories after myId so we don't evaluate anything more recent as if we
        // aren't interested in anything that isn't this node.
        final AtomicBoolean myHistoryFound = new AtomicBoolean(false);
        finishedRepairHistories = finishedRepairHistories.takeWhile((history) -> {
            if (myHistoryFound.get()) return false;

            myHistoryFound.set(history.hostId.equals(myId));
            return true;
        });

        // If there are any hosts with ongoing repair, filter the repair histories to not include nodes whose replicas
        // are ongoing repair.
        Map<UUID, RepairType> hostsBeingRepairedToRepairType = getHostsBeingRepaired(repairType, currentRepairStatus);

        // 3. If I am already actively being repaired in another schedule, defer submitting repairs;  if already
        // repairing for this type, return node so it can take its turn.
        RepairType alreadyRepairingType = hostsBeingRepairedToRepairType.get(myId);
        if (alreadyRepairingType != null)
        {
            if (repairType != alreadyRepairingType)
            {
                logger.info("Deferring repair because I am already actively repairing in schedule {}", hostsBeingRepairedToRepairType.get(myId));
                AutoRepairMetricsManager.getMetrics(repairType).repairDelayedBySchedule.inc();
                return null;
            }
            else if (currentRepairStatus.myRepairHistory != null)
            {
                // if the repair type matches this repair, assume the node was restarted while repairing, return node
                // so it can take its turn.
                logAlreadyMyTurn();
                return currentRepairStatus.myRepairHistory;
            }
        }

        if (!hostsBeingRepairedToRepairType.isEmpty())
        {
            // 4. Extract InetAddresses for each UUID as replicas are identified by their address.
            Map<InetAddressAndPort, UUID> hostsBeingRepaired = getBroadcastAddressToHostIdMap(hostsBeingRepairedToRepairType.keySet());

            // 5. Collect unique replication strategies and group them up with their keyspaces.
            Map<AbstractReplicationStrategy, List<String>> replicationStrategies = getReplicationStrategies();

            // 6. Filter out repair histories who have a replica being repaired, note that this is lazy, given the stream
            //    is completed using findFirst, it should stop as soon as the matching criteria is met.
            finishedRepairHistories = finishedRepairHistories.filter((history) -> !hasReplicaWithOngoingRepair(history,
                                                                                                               myId,
                                                                                                               repairType,
                                                                                                               hostsBeingRepaired,
                                                                                                               hostsBeingRepairedToRepairType,
                                                                                                               replicationStrategies));
        }

        // 7. Select the first (oldest lastRepairFinishTime) repair history without replicas being repaired
        return finishedRepairHistories.findFirst().orElse(null);
    }


    /**
     * @param eligibleHistory       History of node to check
     * @param myId                  Host id of this node, if the repair history is for this node, additional logging will take place.
     * @param myRepairType          repair type being evaluated
     * @param hostsBeingRepaired    Hosts being repaired.
     * @param hostIdToRepairType    mapping of hosts being repaired to the repair type its being repaired for.
     * @param replicationStrategies Mapping of unique replication strategies to keyspaces having that strategy.
     * @return Whether the host for the given eligibleRepairHistory has any replicas in hostsBeingRepaired.
     */
    private static boolean hasReplicaWithOngoingRepair(AutoRepairHistory eligibleHistory,
                                                       UUID myId,
                                                       RepairType myRepairType,
                                                       Map<InetAddressAndPort, UUID> hostsBeingRepaired,
                                                       Map<UUID, RepairType> hostIdToRepairType,
                                                       Map<AbstractReplicationStrategy, List<String>> replicationStrategies)
    {
        // If no broadcast address found for this host id in cluster metadata, just skip it, a node should always
        // see itself in cluster metadata.
        InetAddressAndPort eligibleBroadcastAddress = getBroadcastAddress(eligibleHistory.hostId);
        if (eligibleBroadcastAddress == null)
        {
            return true;
        }

        // For each replication strategy, determine if host being repaired is a replica of the local node.
        for (Map.Entry<AbstractReplicationStrategy, List<String>> entry : replicationStrategies.entrySet())
        {
            AbstractReplicationStrategy replicationStrategy = entry.getKey();
            EndpointsByRange endpointsByRange = replicationStrategy.getRangeAddresses(ClusterMetadata.current());

            // get ranges of the eligible address for the given replication strategy.
            RangesAtEndpoint rangesAtEndpoint = StorageService.instance.getReplicas(replicationStrategy, eligibleBroadcastAddress);
            for (Replica replica : rangesAtEndpoint)
            {
                // get the endpoints involved in this range.
                EndpointsForRange endpointsForRange = endpointsByRange.get(replica.range());
                // For each host in this range...
                for (InetAddressAndPort inetAddressAndPort : endpointsForRange.endpoints())
                {
                    // If the address of the node in the range belongs to a host being repaired, return true.
                    UUID hostId = hostsBeingRepaired.get(inetAddressAndPort);
                    if (hostId != null)
                    {
                        // log if the repair history matches the current running node.
                        InetAddressAndPort myBroadcastAddress = getBroadcastAddress(myId);
                        if (myBroadcastAddress != null && myBroadcastAddress.equals(eligibleBroadcastAddress))
                        {
                            logger.info("Deferring repair because replica {} ({}) with shared ranges for " +
                                        "{} keyspace(s) (e.g. {}) is currently taking its turn for schedule {}",
                                        hostId, inetAddressAndPort, entry.getValue().size(), entry.getValue().get(0),
                                        hostIdToRepairType.get(hostId));
                            AutoRepairMetricsManager.getMetrics(myRepairType).repairDelayedByReplica.inc();
                        }
                        else if (logger.isDebugEnabled())
                        {
                            logger.debug("Not considering node {} ({}) for repair as it has replica {} ({}) with " +
                                         "shared ranges for {} keyspace(s) (e.g. {}) which is currently taking its " +
                                         "turn for schedule {}",
                                         eligibleHistory.hostId, eligibleBroadcastAddress,
                                         hostId, inetAddressAndPort, entry.getValue().size(), entry.getValue().get(0),
                                         hostIdToRepairType.get(hostId));
                        }
                        return true;
                    }
                }
            }
        }

        // No replicas found of eligible host.
        return false;
    }

    private static AutoRepairHistory getHostWithLongestUnrepairTime(List<AutoRepairHistory> autoRepairHistories)
    {
        if (autoRepairHistories == null)
        {
            return null;
        }
        AutoRepairHistory rst = null;
        long oldestTimestamp = Long.MAX_VALUE;
        for (AutoRepairHistory autoRepairHistory : autoRepairHistories)
        {
            if (autoRepairHistory.lastRepairFinishTime < oldestTimestamp)
            {
                rst = autoRepairHistory;
                oldestTimestamp = autoRepairHistory.lastRepairFinishTime;
            }
        }
        return rst;
    }

    public static int getMaxNumberOfNodeRunAutoRepair(RepairType repairType, int groupSize)
    {
        AutoRepairConfig config = AutoRepairService.instance.getAutoRepairConfig();
        if (groupSize == 0)
        {
            return Math.max(config.getParallelRepairCount(repairType), 1);
        }
        // we will use the max number from config between auto_repair_parallel_repair_count_in_group and auto_repair_parallel_repair_percentage_in_group
        int value = Math.max(groupSize * config.getParallelRepairPercentage(repairType) / 100,
                             config.getParallelRepairCount(repairType));
        // make sure at least one node getting repaired
        return Math.max(1, value);
    }

    private static void logAlreadyMyTurn()
    {
        logger.warn("This node already was considered to having an ongoing repair for this repair type, must have " +
                    "been restarted, taking my turn back");
    }

    @VisibleForTesting
    public static RepairTurn myTurnToRunRepair(RepairType repairType, UUID myId)
    {
        try
        {
            Collection<NodeAddresses> allNodesInRing = ClusterMetadata.current().directory.addresses.values();
            logger.info("Total nodes in ring {}", allNodesInRing.size());
            TreeSet<UUID> hostIdsInCurrentRing = getHostIdsInCurrentRing(repairType, allNodesInRing);
            logger.info("Total nodes qualified for repair {}", hostIdsInCurrentRing.size());

            List<AutoRepairHistory> autoRepairHistories = getAutoRepairHistory(repairType);
            Set<UUID> autoRepairHistoryIds = new HashSet<>();

            // 1. Remove any node that is not part of group based on gossip info
            if (autoRepairHistories != null)
            {
                for (AutoRepairHistory nodeHistory : autoRepairHistories)
                {
                    autoRepairHistoryIds.add(nodeHistory.hostId);
                    // clear delete_hosts if the node's delete hosts is not growing for more than two hours
                    AutoRepairConfig config = AutoRepairService.instance.getAutoRepairConfig();
                    if (!nodeHistory.deleteHosts.isEmpty()
                        && config.getAutoRepairHistoryClearDeleteHostsBufferInterval().toSeconds() < TimeUnit.MILLISECONDS.toSeconds(
                    currentTimeMillis() - nodeHistory.deleteHostsUpdateTime
                    ))
                    {
                        clearDeleteHosts(repairType, nodeHistory.hostId);
                        logger.info("Delete hosts for {} for repair type {} has not been updated for more than {} seconds. Delete hosts has been cleared. Delete hosts before clear {}"
                        , nodeHistory.hostId, repairType, config.getAutoRepairHistoryClearDeleteHostsBufferInterval(), nodeHistory.deleteHosts);
                    }
                    else if (!hostIdsInCurrentRing.contains(nodeHistory.hostId))
                    {
                        if (nodeHistory.deleteHosts.size() > Math.max(2, hostIdsInCurrentRing.size() * 0.5))
                        {
                            // More than half of the groups thinks the record should be deleted
                            logger.info("{} think {} is orphan node, will delete auto repair history for repair type {}.", nodeHistory.deleteHosts, nodeHistory.hostId, repairType);
                            deleteAutoRepairHistory(repairType, nodeHistory.hostId);
                        }
                        else
                        {
                            // I think this host should be deleted
                            logger.info("I({}) think {} is not part of ring, vote to delete it for repair type {}.", myId, nodeHistory.hostId, repairType);
                            addHostIdToDeleteHosts(repairType, myId, nodeHistory.hostId);
                        }
                    }
                }
            }

            // 2. Add node to auto repair history table if a node is in gossip info
            for (UUID hostId : hostIdsInCurrentRing)
            {
                if (!autoRepairHistoryIds.contains(hostId))
                {
                    logger.info("{} for repair type {} doesn't exist in the auto repair history table, insert a new record.", repairType, hostId);
                    long timestamp = currentTimeMillis();
                    insertNewRepairHistory(repairType, hostId, timestamp, timestamp);
                }
            }

            // get updated current repair status
            CurrentRepairStatus currentRepairStatus = getCurrentRepairStatus(repairType, getAutoRepairHistory(repairType), myId);
            if (currentRepairStatus != null)
            {
                if (logger.isDebugEnabled())
                {
                    logger.debug("Latest repair status {}", currentRepairStatus);
                }
                //check if I am forced to run repair
                for (AutoRepairHistory history : currentRepairStatus.historiesWithoutOnGoingRepair)
                {
                    if (history.forceRepair && history.hostId.equals(myId))
                    {
                        return MY_TURN_FORCE_REPAIR;
                    }
                }
            }

            // check if node was already indicated as having an ongoing repair, this may happen when a node restarts
            // before finishing repairing.
            if (currentRepairStatus != null && currentRepairStatus.getAllHostsWithOngoingRepair().contains(myId))
            {
                logAlreadyMyTurn();

                // use the previously chosen turn.
                if (currentRepairStatus.myRepairHistory != null && currentRepairStatus.myRepairHistory.repairTurn != null)
                {
                    return RepairTurn.valueOf(currentRepairStatus.myRepairHistory.repairTurn);
                }
                else
                {
                    return MY_TURN;
                }
            }

            int parallelRepairNumber = getMaxNumberOfNodeRunAutoRepair(repairType,
                                                                       autoRepairHistories == null ? 0 : autoRepairHistories.size());
            logger.info("Will run repairs concurrently on {} node(s)", parallelRepairNumber);
            if (currentRepairStatus == null || parallelRepairNumber > currentRepairStatus.hostIdsWithOnGoingRepair.size())
            {
                // more repairs can be run, I might be the new one
                if (autoRepairHistories != null)
                {
                    logger.info("Auto repair history table has {} records", autoRepairHistories.size());
                }
                else
                {
                    // try to fetch again
                    autoRepairHistories = getAutoRepairHistory(repairType);
                    if (autoRepairHistories == null)
                    {
                        logger.error("No record found");
                        return NOT_MY_TURN;
                    }

                    currentRepairStatus = getCurrentRepairStatus(repairType, autoRepairHistories, myId);
                }

                UUID priorityHostId = null;
                if (currentRepairStatus.priority != null)
                {
                    for (UUID priorityID : currentRepairStatus.priority)
                    {
                        // remove ids doesn't belong to this ring
                        if (!hostIdsInCurrentRing.contains(priorityID))
                        {
                            logger.info("{} is not part of the current ring, will be removed from priority list.", priorityID);
                            removePriorityStatus(repairType, priorityID);
                        }
                        else
                        {
                            priorityHostId = priorityID;
                            break;
                        }
                    }
                }

                if (priorityHostId != null && !myId.equals(priorityHostId))
                {
                    logger.info("Priority list is not empty and I'm not the first node in the list, not my turn." +
                                "First node in priority list is {}", getBroadcastAddress(priorityHostId));
                    return NOT_MY_TURN;
                }

                if (myId.equals(priorityHostId))
                {
                    //I have a priority for repair hence its my turn now
                    return MY_TURN_DUE_TO_PRIORITY;
                }

                // Determine if this node is the most eligible host to repair.
                AutoRepairHistory nodeToBeRepaired = getMostEligibleHostToRepair(repairType, currentRepairStatus, myId);
                if (nodeToBeRepaired != null)
                {
                    if (nodeToBeRepaired.hostId.equals(myId))
                    {
                        logger.info("This node is selected to be repaired for repair type {}", repairType);
                        return MY_TURN;
                    }

                    // log which node is next, which is helpful for debugging
                    logger.info("Next node to be repaired for repair type {}: {} ({})", repairType,
                                getBroadcastAddress(nodeToBeRepaired.hostId),
                                nodeToBeRepaired);
                }

                // If this node is not identified as most eligible, set the repair lag time.
                if (currentRepairStatus.myRepairHistory != null)
                {
                    AutoRepairMetricsManager.getMetrics(repairType)
                                            .recordRepairStartLag(currentRepairStatus.myRepairHistory.lastRepairFinishTime);
                }
            }
            else if (currentRepairStatus.hostIdsWithOnGoingForceRepair.contains(myId))
            {
                return MY_TURN_FORCE_REPAIR;
            }
            // for some reason I was not done with the repair hence resume (maybe node restart in-between, etc.)
            return currentRepairStatus.hostIdsWithOnGoingRepair.contains(myId) ? MY_TURN : NOT_MY_TURN;
        }
        catch (Exception e)
        {
            logger.error("Exception while deciding node's turn:", e);
        }
        return NOT_MY_TURN;
    }

    static void deleteAutoRepairHistory(RepairType repairType, UUID hostId)
    {
        //delete the given hostId
        delStatementRepairHistory.execute(QueryState.forInternalCalls(),
                                          QueryOptions.forInternalCalls(internalQueryCL,
                                                                        Lists.newArrayList(ByteBufferUtil.bytes(repairType.toString()),
                                                                                           ByteBufferUtil.bytes(hostId))), Dispatcher.RequestTime.forImmediateExecution());
    }

    static void updateStartAutoRepairHistory(RepairType repairType, UUID myId, long timestamp, RepairTurn turn)
    {
        recordStartRepairHistoryStatement.execute(QueryState.forInternalCalls(),
                                                  QueryOptions.forInternalCalls(internalQueryCL,
                                                                                Lists.newArrayList(ByteBufferUtil.bytes(timestamp),
                                                                                                   ByteBufferUtil.bytes(turn.name()),
                                                                                                   ByteBufferUtil.bytes(repairType.toString()),
                                                                                                   ByteBufferUtil.bytes(myId)
                                                                                )), Dispatcher.RequestTime.forImmediateExecution());
    }

    static void updateFinishAutoRepairHistory(RepairType repairType, UUID myId, long timestamp, boolean forceTurn)
    {
        ModificationStatement stmt = forceTurn ? recordFinishForceRepairHistoryStatement : recordFinishRepairHistoryStatement;
        stmt.execute(QueryState.forInternalCalls(),
                     QueryOptions.forInternalCalls(internalQueryCL,
                                                   Lists.newArrayList(ByteBufferUtil.bytes(timestamp),
                                                                      ByteBufferUtil.bytes(repairType.toString()),
                                                                      ByteBufferUtil.bytes(myId)
                                                   )), Dispatcher.RequestTime.forImmediateExecution());
        logger.info("Auto repair finished for {}", myId);
    }

    public static void insertNewRepairHistory(RepairType repairType, UUID hostId, long startTime, long finishTime)
    {
        try
        {
            insertNewRepairHistoryOrThrow(repairType, hostId, startTime, finishTime);
        }
        catch (Exception e)
        {
            logger.error("Exception in inserting new repair history:", e);
        }
    }

    private static void insertNewRepairHistoryOrThrow(RepairType repairType, UUID hostId, long startTime, long finishTime)
    {
        Keyspace autoRepairKS = Schema.instance.getKeyspaceInstance(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME);
        ConsistencyLevel cl = autoRepairKS.getReplicationStrategy().getClass() == NetworkTopologyStrategy.class ?
                              ConsistencyLevel.LOCAL_SERIAL : null;

        UntypedResultSet resultSet;
        ResultMessage.Rows resultMessage = (ResultMessage.Rows) insertNewRepairHistoryStatement.execute(
        QueryState.forInternalCalls(), QueryOptions.create(internalQueryCL, Lists.newArrayList(
        ByteBufferUtil.bytes(repairType.toString()),
        ByteBufferUtil.bytes(hostId),
        ByteBufferUtil.bytes(startTime),
        ByteBufferUtil.bytes(finishTime),
        ByteBufferUtil.bytes(currentTimeMillis())
        ), false, PageSize.NONE, null, cl, ProtocolVersion.CURRENT, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME),
        Dispatcher.RequestTime.forImmediateExecution());
        resultSet = UntypedResultSet.create(resultMessage.result);
        boolean applied = resultSet.one().getBoolean(ModificationStatement.CAS_RESULT_COLUMN.toString());
        if (applied)
        {
            logger.info("Successfully inserted a new auto repair history record for host id: {}", hostId);
        }
        else
        {
            logger.info("Record exists, no need to insert again for host id: {}", hostId);
        }
    }

    public static void insertNewRepairHistory(RepairType repairType, long startTime, long finishTime)
    {
        UUID hostId = StorageService.instance.getHostIdForEndpoint(FBUtilities.getBroadcastAddressAndPort());
        insertNewRepairHistory(repairType, hostId, startTime, finishTime);
    }

    public static void addHostIdToDeleteHosts(RepairType repairType, UUID myID, UUID hostToBeDeleted)
    {
        SetSerializer<UUID> serializer = SetSerializer.getInstance(UUIDSerializer.instance, UTF8Type.instance.comparatorSet);
        addHostIDToDeleteHostsStatement.execute(QueryState.forInternalCalls(),
                                                QueryOptions.forInternalCalls(internalQueryCL,
                                                                              Lists.newArrayList(serializer.serialize(new HashSet<>(Arrays.asList(myID))),
                                                                                                 ByteBufferUtil.bytes(currentTimeMillis()),
                                                                                                 ByteBufferUtil.bytes(repairType.toString()),
                                                                                                 ByteBufferUtil.bytes(hostToBeDeleted)
                                                                              )), Dispatcher.RequestTime.forImmediateExecution());
    }

    public static void addPriorityHosts(RepairType repairType, Set<InetAddressAndPort> hosts)
    {
        Set<UUID> hostIds = new HashSet<>();
        for (InetAddressAndPort host : hosts)
        {
            //find hostId from IP address
            UUID hostId = ClusterMetadata.current().directory.hostId(ClusterMetadata.current().directory.peerId(host));
            hostIds.add(hostId);
            if (hostId != null)
            {
                logger.info("Add host {} to the priority list", hostId);
            }
        }
        if (!hostIds.isEmpty())
        {
            SetSerializer<UUID> serializer = SetSerializer.getInstance(UUIDSerializer.instance, UTF8Type.instance.comparatorSet);
            addPriorityHost.execute(QueryState.forInternalCalls(),
                                    QueryOptions.forInternalCalls(internalQueryCL,
                                                                  Lists.newArrayList(serializer.serialize(hostIds),
                                                                                     ByteBufferUtil.bytes(repairType.toString()))),
                                    Dispatcher.RequestTime.forImmediateExecution());
        }
    }

    static void removePriorityStatus(RepairType repairType, UUID hostId)
    {
        logger.info("Remove host {} from priority list", hostId);
        delStatementPriorityStatus.execute(QueryState.forInternalCalls(),
                                           QueryOptions.forInternalCalls(internalQueryCL,
                                                                         Lists.newArrayList(ByteBufferUtil.bytes(hostId),
                                                                                            ByteBufferUtil.bytes(repairType.toString()))),
                                           Dispatcher.RequestTime.forImmediateExecution());
    }

    public static Set<UUID> getPriorityHostIds(RepairType repairType)
    {
        UntypedResultSet repairPriorityResult;

        ResultMessage.Rows repairPriorityRows = selectStatementRepairPriority.execute(QueryState.forInternalCalls(),
                                                                                      QueryOptions.forInternalCalls(internalQueryCL, Lists.newArrayList(ByteBufferUtil.bytes(repairType.toString()))), Dispatcher.RequestTime.forImmediateExecution());
        repairPriorityResult = UntypedResultSet.create(repairPriorityRows.result);

        Set<UUID> priorities = null;
        if (!repairPriorityResult.isEmpty())
        {
            // there should be only one row
            UntypedResultSet.Row row = repairPriorityResult.one();
            priorities = row.getSet(COL_REPAIR_PRIORITY, UUIDType.instance);
        }
        if (priorities != null)
        {
            return priorities;
        }
        return Collections.emptySet();
    }

    public static Set<InetAddressAndPort> getPriorityHosts(RepairType repairType)
    {
        Set<InetAddressAndPort> hosts = new HashSet<>();
        for (UUID hostId : getPriorityHostIds(repairType))
        {
            InetAddressAndPort broadcastAddress = getBroadcastAddress(hostId);
            if (broadcastAddress == null)
            {
                logger.warn("Could not resolve broadcastAddress for {}, skipping considering it as a priority host", hostId);
                continue;
            }
            hosts.add(broadcastAddress);
        }
        return hosts;
    }

    public static boolean shouldConsiderKeyspace(Keyspace ks)
    {
        AbstractReplicationStrategy replicationStrategy = ks.getReplicationStrategy();
        boolean repair = true;
        if (replicationStrategy instanceof NetworkTopologyStrategy)
        {
            Set<String> datacenters = ((NetworkTopologyStrategy) replicationStrategy).getDatacenters();
            String localDC = DatabaseDescriptor.getLocator().local().datacenter;
            if (!datacenters.contains(localDC))
            {
                repair = false;
            }
        }
        if (replicationStrategy instanceof LocalStrategy || replicationStrategy instanceof MetaStrategy)
        {
            repair = false;
        }
        if (ks.getName().equalsIgnoreCase(SchemaConstants.TRACE_KEYSPACE_NAME))
        {
            // by default, ignore the tables under system_traces as they do not have
            // that much important data
            repair = false;
        }
        return repair;
    }

    public static boolean tableMaxRepairTimeExceeded(RepairType repairType, long startTime)
    {
        long tableRepairTimeSoFar = TimeUnit.MILLISECONDS.toSeconds
                                                         (currentTimeMillis() - startTime);
        return AutoRepairService.instance.getAutoRepairConfig().getAutoRepairTableMaxRepairTime(repairType).toSeconds() <
               tableRepairTimeSoFar;
    }

    public static boolean keyspaceMaxRepairTimeExceeded(RepairType repairType, long startTime, int numOfTablesToBeRepaired)
    {
        long keyspaceRepairTimeSoFar = TimeUnit.MILLISECONDS.toSeconds((currentTimeMillis() - startTime));
        return (long) AutoRepairService.instance.getAutoRepairConfig().getAutoRepairTableMaxRepairTime(repairType).toSeconds() *
               numOfTablesToBeRepaired < keyspaceRepairTimeSoFar;
    }

    public static List<String> getAllMVs(RepairType repairType, Keyspace keyspace, TableMetadata tableMetadata)
    {
        List<String> allMvs = new ArrayList<>();
        if (AutoRepairService.instance.getAutoRepairConfig().getMaterializedViewRepairEnabled(repairType) && keyspace.getMetadata().views != null)
        {
            Iterator<ViewMetadata> views = keyspace.getMetadata().views.forTable(tableMetadata.id).iterator();
            while (views.hasNext())
            {
                String viewName = views.next().name();
                logger.info("Adding MV to the list {}.{}.{}", keyspace.getName(), tableMetadata.name, viewName);
                allMvs.add(viewName);
            }
        }
        return allMvs;
    }

    public static void runRepairOnNewlyBootstrappedNodeIfEnabled()
    {
        AutoRepairConfig repairConfig = DatabaseDescriptor.getAutoRepairConfig();
        if (repairConfig.isAutoRepairSchedulingEnabled())
        {
            for (AutoRepairConfig.RepairType rType : AutoRepairConfig.RepairType.values())
                if (repairConfig.isAutoRepairEnabled(rType) && repairConfig.getForceRepairNewNode(rType))
                    AutoRepairUtils.setForceRepairNewNode(rType);
        }
    }

    public static Collection<Range<Token>> split(Range<Token> tokenRange, int numberOfSplits)
    {
        Collection<Range<Token>> ranges;
        Optional<Splitter> splitter = DatabaseDescriptor.getPartitioner().splitter();
        if (splitter.isEmpty())
        {
            NoSpamLogger.log(logger, NoSpamLogger.Level.WARN, 30, TimeUnit.MINUTES, "Partitioner {} does not support splitting, falling back to splitting by token range", DatabaseDescriptor.getPartitioner());
            ranges = Collections.singleton(tokenRange);
        }
        else
        {
            ranges = splitter.get().split(Collections.singleton(tokenRange), numberOfSplits);
        }
        return ranges;
    }

    /**
     * Finds a list of SSTables for a given {@code repairType},
     * {@code keyspace}, {@code table}, and {@code tokenRange} and then it internally calls
     * another API {@code AutoRepairUtils.getSizesForRangeOfSSTables}, which figures out the estimated data size.
     *
     * @param repairType the repair type (e.g., FULL, INCREMENTAL)
     * @param keyspace   the keyspace name
     * @param table      the table name
     * @param tokenRange the token range to evaluate
     * @return an estimate representing the number of partitions, size in range, and total size
     */
    static SizeEstimate getRangeSizeEstimate(RepairType repairType, String keyspace, String table, Range<Token> tokenRange)
    {
        logger.debug("Calculating size estimate for {}.{} for range {}", keyspace, table, tokenRange);
        try (Refs<SSTableReader> refs = RepairTokenRangeSplitter.getSSTableReaderRefs(repairType, keyspace, table, tokenRange))
        {
            SizeEstimate estimate = getSizesForRangeOfSSTables(repairType, keyspace, table, tokenRange, refs);
            logger.debug("Generated size estimate {}", estimate);
            return estimate;
        }
    }
    /**
     * Calculates the size estimation qualified to be repaired for a given {@code repairType},
     * {@code keyspace}, {@code table}, {@code tokenRange}, and {@code refs}.
     * <p>
     * If the compression is enabled, then the size will be an estimate, otherwise it will be accurate.
     * </p>
     *
     * @param repairType
     * @param keyspace
     * @param table
     * @param tokenRange
     * @param refs
     * @return an estimate representing the number of partitions, size in range, and total size
     */
    static SizeEstimate getSizesForRangeOfSSTables(RepairType repairType, String keyspace, String table,
                                                   Range<Token> tokenRange, Refs<SSTableReader> refs)
    {
        List<Range<Token>> singletonRange = Collections.singletonList(tokenRange);
        PartitionKeyUnion partitionKeys = new PartitionKeyUnion();
        long approxBytesInRange = 0L;
        long totalBytes = 0L;

        for (SSTableReader reader : refs)
        {
            try
            {
                if (reader.openReason == SSTableReader.OpenReason.EARLY)
                    continue;
                CompactionMetadata metadata = (CompactionMetadata) reader.descriptor.getMetadataSerializer().deserialize(reader.descriptor, MetadataType.COMPACTION);
                if (metadata != null)
                    partitionKeys.add(metadata.cardinalityEstimator);

                // use onDiskLength, which is the actual size of the SSTable data file.
                long sstableSize = reader.onDiskLength();
                totalBytes += sstableSize;

                // get the on disk size for the token range, note for compressed data this includes the full
                // chunks the start and end ranges are found in.
                long approximateRangeBytesInSSTable = reader.onDiskSizeForPartitionPositions(reader.getPositionsForRanges(singletonRange));
                approxBytesInRange += Math.min(approximateRangeBytesInSSTable, sstableSize);
            }
            catch (IOException | CardinalityMergeException e)
            {
                logger.error("Error calculating size estimate for {}.{} for range {} on {}", keyspace, table, tokenRange, reader, e);
            }
        }

        long partitions = 0L;
        if (totalBytes > 0)
        {
            // use the ratio from size to estimate the partitions in the range as well
            double ratio = approxBytesInRange / (double) totalBytes;
            partitions = (long) Math.max(1, Math.ceil(partitionKeys.cardinality() * ratio));
        }
        return new SizeEstimate(repairType, keyspace, table, tokenRange, partitions, approxBytesInRange, totalBytes);
    }

    /**
     * Calculates the token ranges owned by this node for a given keyspace.
     *
     * @param primaryRangeOnly whether to use only primary token ranges or include replicated ones
     * @param keyspaceName     the name of the keyspace
     * @return one or more token ranges owned by this node
     */
    static List<Range<Token>> getTokenRanges(boolean primaryRangeOnly, String keyspaceName)
    {
        // Collect all applicable token ranges
        Collection<Range<Token>> wrappedRanges;
        if (primaryRangeOnly)
        {
            wrappedRanges = TokenRingUtils.getPrimaryRangesForEndpoint(keyspaceName, FBUtilities.getBroadcastAddressAndPort());
        }
        else
        {
            wrappedRanges = StorageService.instance.getLocalRanges(keyspaceName);
        }

        // Unwrap each range as we need to account for ranges that overlap the ring
        List<Range<Token>> ranges = new ArrayList<>();
        for (Range<Token> wrappedRange : wrappedRanges)
        {
            ranges.addAll(wrappedRange.unwrap());
        }
        return ranges;
    }

    /**
     * Calculates the total bytes to be repaired for a given keyspace and list of tables.
     *
     * @param repairType       the repair type (e.g., FULL, INCREMENTAL)
     * @param keyspaceName     the name of the keyspace
     * @param tableNames       the list of tables
     * @return a key-value map where the key is {@code keyspaceName.tableName} and the value is the number of bytes
     * to be repaired.
     */
    public static Map<String, Map<Range<Token>, SizeEstimate>> calcTotalBytesToBeRepaired(RepairType repairType, String keyspaceName, List<String> tableNames, List<Range<Token>> tokenRanges)
    {
        Map<String, Map<Range<Token>, SizeEstimate>> ksTablesEstimatedBytes = new HashMap<>();
        for (String tableName : tableNames)
        {
            String ksTable = getKeyspaceTableName(keyspaceName, tableName);
            ksTablesEstimatedBytes.computeIfAbsent(ksTable, k -> new HashMap<>());
            Map<Range<Token>, SizeEstimate> tokenToSize = ksTablesEstimatedBytes.get(ksTable);
            for (Range<Token> tokenRange : tokenRanges)
            {
                SizeEstimate tableAssignments = getRangeSizeEstimate(repairType, keyspaceName, tableName, tokenRange);
                tokenToSize.put(tokenRange, tableAssignments);
            }
        }
        return ksTablesEstimatedBytes;
    }

    public static String getKeyspaceTableName(String keyspace, String table)
    {
        return keyspace + "." + table;
    }

    /**
     * Represents a size estimate by both bytes and partition count for a given keyspace and table for a token range.
     */
    @VisibleForTesting
    protected static class SizeEstimate
    {
        public final RepairType repairType;
        public final String keyspace;
        public final String table;
        public final Range<Token> tokenRange;
        public final long partitions;
        public final long sizeInRange;
        public final long totalSize;
        /**
         * Size to consider in the repair. For incremental repair, we want to consider the total size
         * of the estimate as we have to factor in anticompacting the entire SSTable.
         * For full repair, just use the size containing the range.
         */
        public final long sizeForRepair;

        public SizeEstimate(RepairType repairType,
                            String keyspace, String table, Range<Token> tokenRange,
                            long partitions, long sizeInRange, long totalSize)
        {
            this.repairType = repairType;
            this.keyspace = keyspace;
            this.table = table;
            this.tokenRange = tokenRange;
            this.partitions = partitions;
            this.sizeInRange = sizeInRange;
            this.totalSize = totalSize;

            this.sizeForRepair = repairType == RepairType.INCREMENTAL ? totalSize : sizeInRange;
        }

        @Override
        public String toString()
        {
            return "SizeEstimate{" +
                   "repairType=" + repairType +
                   ", keyspace='" + keyspace + '\'' +
                   ", table='" + table + '\'' +
                   ", tokenRange=" + tokenRange +
                   ", partitions=" + partitions +
                   ", sizeInRange=" + sizeInRange +
                   ", totalSize=" + totalSize +
                   ", sizeForRepair=" + sizeForRepair +
                   '}';
        }
    }
}
