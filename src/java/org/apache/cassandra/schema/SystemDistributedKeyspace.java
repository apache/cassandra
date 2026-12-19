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
package org.apache.cassandra.schema;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Joiner;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.statements.schema.CreateTableStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.compression.CompressionDictionary;
import org.apache.cassandra.db.compression.CompressionDictionary.LightweightCompressionDictionary;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.repair.CommonRange;
import org.apache.cassandra.repair.messages.RepairOption;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static java.lang.String.format;
import static org.apache.cassandra.utils.ByteBufferUtil.bytes;

public final class SystemDistributedKeyspace
{
    private SystemDistributedKeyspace()
    {
    }

    public static final String NAME = "system_distributed";

    public static final int DEFAULT_RF = CassandraRelevantProperties.SYSTEM_DISTRIBUTED_DEFAULT_RF.getInt();
    private static final Logger logger = LoggerFactory.getLogger(SystemDistributedKeyspace.class);

    /**
     * Generation is used as a timestamp for automatic table creation on startup.
     * If you make any changes to the tables below, make sure to increment the
     * generation and document your change here.
     *
     * gen 0: original definition in 2.2
     * gen 1: (pre-)add options column to parent_repair_history in 3.0, 3.11
     * gen 2: (pre-)add coordinator_port and participants_v2 columns to repair_history in 3.0, 3.11, 4.0
     * gen 3: gc_grace_seconds raised from 0 to 10 days in CASSANDRA-12954 in 3.11.0
     * gen 4: compression chunk length reduced to 16KiB, memtable_flush_period_in_ms now unset on all tables in 4.0
     * gen 5: add ttl and TWCS to repair_history tables
     * gen 6: add denylist table
     * gen 7: add auto_repair_history and auto_repair_priority tables for AutoRepair feature
     * gen 8: add compression_dictionaries for dictionary-based compression algorithms (e.g. zstd)
     * gen 9: add index_build_status table for CASSANDRA-21264
     *
     * // TODO: TCM - how do we evolve these tables?
     */
    public static final long GENERATION = 9;

    public static final String REPAIR_HISTORY = "repair_history";

    public static final String PARENT_REPAIR_HISTORY = "parent_repair_history";

    public static final String VIEW_BUILD_STATUS = "view_build_status";

    public static final String PARTITION_DENYLIST_TABLE = "partition_denylist";

    public static final String AUTO_REPAIR_HISTORY = "auto_repair_history";

    public static final String AUTO_REPAIR_PRIORITY = "auto_repair_priority";

    public static final String COMPRESSION_DICTIONARIES = "compression_dictionaries";

    public static final String INDEX_BUILD_STATUS = "index_build_status";

    public static final Set<String> TABLE_NAMES = ImmutableSet.of(REPAIR_HISTORY, PARENT_REPAIR_HISTORY,
                                                                  VIEW_BUILD_STATUS, PARTITION_DENYLIST_TABLE,
                                                                  AUTO_REPAIR_HISTORY, AUTO_REPAIR_PRIORITY,
                                                                  COMPRESSION_DICTIONARIES, INDEX_BUILD_STATUS);

    public static final String REPAIR_HISTORY_CQL = "CREATE TABLE IF NOT EXISTS %s ("
                                                     + "keyspace_name text,"
                                                     + "columnfamily_name text,"
                                                     + "id timeuuid,"
                                                     + "parent_id timeuuid,"
                                                     + "range_begin text,"
                                                     + "range_end text,"
                                                     + "coordinator inet,"
                                                     + "coordinator_port int,"
                                                     + "participants set<inet>,"
                                                     + "participants_v2 set<text>,"
                                                     + "exception_message text,"
                                                     + "exception_stacktrace text,"
                                                     + "status text,"
                                                     + "started_at timestamp,"
                                                     + "finished_at timestamp,"
                                                     + "PRIMARY KEY ((keyspace_name, columnfamily_name), id))";

    private static final TableMetadata RepairHistory =
        parse(REPAIR_HISTORY, "Repair history", REPAIR_HISTORY_CQL)
        .defaultTimeToLive((int) TimeUnit.DAYS.toSeconds(30))
        .compaction(CompactionParams.twcs(ImmutableMap.of("compaction_window_unit","DAYS",
                                                          "compaction_window_size","1")))
        .build();

    public static final String PARENT_REPAIR_HISTORY_CQL = "CREATE TABLE IF NOT EXISTS %s ("
                                                            + "parent_id timeuuid,"
                                                            + "keyspace_name text,"
                                                            + "columnfamily_names set<text>,"
                                                            + "started_at timestamp,"
                                                            + "finished_at timestamp,"
                                                            + "exception_message text,"
                                                            + "exception_stacktrace text,"
                                                            + "requested_ranges set<text>,"
                                                            + "successful_ranges set<text>,"
                                                            + "options map<text, text>,"
                                                            + "PRIMARY KEY (parent_id))";
    private static final TableMetadata ParentRepairHistory =
        parse(PARENT_REPAIR_HISTORY, "Repair history", PARENT_REPAIR_HISTORY_CQL)
        .defaultTimeToLive((int) TimeUnit.DAYS.toSeconds(30))
        .compaction(CompactionParams.twcs(ImmutableMap.of("compaction_window_unit","DAYS",
                                                          "compaction_window_size","1")))
        .build();

    public static final String VIEW_BUILD_STATUS_CQL = "CREATE TABLE IF NOT EXISTS %s ("
                                                       + "keyspace_name text,"
                                                       + "view_name text,"
                                                       + "host_id uuid,"
                                                       + "status text,"
                                                       + "PRIMARY KEY ((keyspace_name, view_name), host_id))";
    private static final TableMetadata ViewBuildStatus =
        parse(VIEW_BUILD_STATUS, "Materialized View build status", VIEW_BUILD_STATUS_CQL).build();

    public static final String PARTITION_DENYLIST_CQL = "CREATE TABLE IF NOT EXISTS %s ("
                                                        + "ks_name text,"
                                                        + "table_name text,"
                                                        + "key blob,"
                                                        + "PRIMARY KEY ((ks_name, table_name), key))";
    private static final TableMetadata PartitionDenylistTable =
        parse(PARTITION_DENYLIST_TABLE, "Partition keys which have been denied access", PARTITION_DENYLIST_CQL).build();

    public static final String AUTO_REPAIR_HISTORY_CQL = "CREATE TABLE IF NOT EXISTS %s ("
                            + "host_id uuid,"
                            + "repair_type text,"
                            + "repair_turn text,"
                            + "repair_start_ts timestamp,"
                            + "repair_finish_ts timestamp,"
                            + "delete_hosts set<uuid>,"
                            + "delete_hosts_update_time timestamp,"
                            + "force_repair boolean,"
                            + "PRIMARY KEY (repair_type, host_id))";

    private static final TableMetadata AutoRepairHistoryTable =
            parse(AUTO_REPAIR_HISTORY, "Auto repair history for each node", AUTO_REPAIR_HISTORY_CQL).build();

    public static final String AUTO_REPAIR_PRIORITY_CQL =  "CREATE TABLE IF NOT EXISTS %s ("
                            + "repair_type text,"
                            + "repair_priority set<uuid>,"
                            + "PRIMARY KEY (repair_type))";

    private static final TableMetadata AutoRepairPriorityTable =
            parse(AUTO_REPAIR_PRIORITY, "Auto repair priority for each group", AUTO_REPAIR_PRIORITY_CQL).build();

    public static final String COMPRESSION_DICTIONARIES_CQL = "CREATE TABLE IF NOT EXISTS %s (" +
                                                              "keyspace_name text," +
                                                              "table_name text," +
                                                              "table_id text," +
                                                              "kind text," +
                                                              "dict_id bigint," +
                                                              "dict blob," +
                                                              "dict_length int," +
                                                              "dict_checksum int," +
                                                              "created_at timestamp," +
                                                              "PRIMARY KEY ((keyspace_name, table_name), table_id, dict_id)) " +
                                                              "WITH CLUSTERING ORDER BY (table_id DESC, dict_id DESC)"; // in order to retrieve the latest dictionary; the contract is the newer the dictionary the larger the dict_id

    private static final TableMetadata CompressionDictionariesTable =
        parse(COMPRESSION_DICTIONARIES, "Compression dictionaries for applicable tables", COMPRESSION_DICTIONARIES_CQL).build();

    // One partition per node and one row per index. The static version changes on every write to the partition, so
    // pollers can find changed nodes by reading only partition heads.
    public static final String INDEX_BUILD_STATUS_CQL = "CREATE TABLE IF NOT EXISTS %s (" +
                                                        "node_id int," +
                                                        "keyspace_name text," +
                                                        "index_name text," +
                                                        "status text," +
                                                        "version timeuuid static," +
                                                        "PRIMARY KEY ((node_id), keyspace_name, index_name))";
    private static final TableMetadata IndexBuildStatus =
            parse(INDEX_BUILD_STATUS, "Index build status", INDEX_BUILD_STATUS_CQL).build();

    private static TableMetadata.Builder parse(String table, String description, String cql)
    {
        return CreateTableStatement.parse(format(cql, table), SchemaConstants.DISTRIBUTED_KEYSPACE_NAME)
                                   .id(TableId.forSystemTable(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, table))
                                   .comment(description);
    }

    @VisibleForTesting
    public static KeyspaceMetadata metadata()
    {
        return KeyspaceMetadata.create(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                       KeyspaceParams.simple(Math.max(DEFAULT_RF, DatabaseDescriptor.getDefaultKeyspaceRF())),
                                       Tables.of(RepairHistory, ParentRepairHistory,
                                                 ViewBuildStatus, IndexBuildStatus, PartitionDenylistTable,
                                                 AutoRepairHistoryTable, AutoRepairPriorityTable,
                                                 CompressionDictionariesTable));
    }

    public static void startParentRepair(TimeUUID parent_id, String keyspaceName, String[] cfnames, RepairOption options)
    {
        Collection<Range<Token>> ranges = options.getRanges();
        String query = "INSERT INTO %s.%s (parent_id, keyspace_name, columnfamily_names, requested_ranges, started_at,          options)"+
                                 " VALUES (%s,        '%s',          { '%s' },           { '%s' },          to_timestamp(now()), { %s })";
        String fmtQry = format(query,
                                      SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                      PARENT_REPAIR_HISTORY,
                                      parent_id.toString(),
                                      keyspaceName,
                                      Joiner.on("','").join(cfnames),
                                      Joiner.on("','").join(ranges),
                                      toCQLMap(options.asMap(), RepairOption.RANGES_KEY, RepairOption.COLUMNFAMILIES_KEY));
        processSilent(fmtQry);
    }

    private static String toCQLMap(Map<String, String> options, String ... ignore)
    {
        Set<String> toIgnore = Sets.newHashSet(ignore);
        StringBuilder map = new StringBuilder();
        boolean first = true;
        for (Map.Entry<String, String> entry : options.entrySet())
        {
            if (!toIgnore.contains(entry.getKey()))
            {
                if (!first)
                    map.append(',');
                first = false;
                map.append(format("'%s': '%s'", entry.getKey(), entry.getValue()));
            }
        }
        return map.toString();
    }

    public static void failParentRepair(TimeUUID parent_id, Throwable t)
    {
        String query = "UPDATE %s.%s SET finished_at = to_timestamp(now()), exception_message=?, exception_stacktrace=? WHERE parent_id=%s";

        StringWriter sw = new StringWriter();
        PrintWriter pw = new PrintWriter(sw);
        t.printStackTrace(pw);
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, PARENT_REPAIR_HISTORY, parent_id.toString());
        String message = t.getMessage();
        processSilent(fmtQuery, message != null ? message : "", sw.toString());
    }

    public static void successfulParentRepair(TimeUUID parent_id, Collection<Range<Token>> successfulRanges)
    {
        String query = "UPDATE %s.%s SET finished_at = to_timestamp(now()), successful_ranges = {'%s'} WHERE parent_id=%s";
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, PARENT_REPAIR_HISTORY, Joiner.on("','").join(successfulRanges), parent_id.toString());
        processSilent(fmtQuery);
    }

    public static void startRepairs(TimeUUID id, TimeUUID parent_id, String keyspaceName, String[] cfnames, CommonRange commonRange)
    {
        InetAddressAndPort coordinator = FBUtilities.getBroadcastAddressAndPort();
        Set<String> participants = Sets.newHashSet();
        Set<String> participants_v2 = Sets.newHashSet();

        for (InetAddressAndPort endpoint : commonRange.endpoints)
        {
            participants.add(endpoint.getHostAddress(false));
            participants_v2.add(endpoint.getHostAddressAndPort());
        }

        String query =
                "INSERT INTO %s.%s (keyspace_name, columnfamily_name, id, parent_id, range_begin, range_end, coordinator, coordinator_port, participants, participants_v2, status, started_at) " +
                        "VALUES (   '%s',          '%s',              %s, %s,        '%s',        '%s',      '%s',        %d,               { '%s' },     { '%s' },        '%s',   to_timestamp(now()))";
        String queryWithoutNewColumns =
                "INSERT INTO %s.%s (keyspace_name, columnfamily_name, id, parent_id, range_begin, range_end, coordinator, participants, status, started_at) " +
                        "VALUES (   '%s',          '%s',              %s, %s,        '%s',        '%s',      '%s',               { '%s' },        '%s',   to_timestamp(now()))";

        for (String cfname : cfnames)
        {
            for (Range<Token> range : commonRange.ranges)
            {
                String fmtQry;
                fmtQry = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, REPAIR_HISTORY,
                                keyspaceName,
                                cfname,
                                id.toString(),
                                parent_id.toString(),
                                range.left.toString(),
                                range.right.toString(),
                                coordinator.getHostAddress(false),
                                coordinator.getPort(),
                                Joiner.on("', '").join(participants),
                                Joiner.on("', '").join(participants_v2),
                                RepairState.STARTED.toString());
                processSilent(fmtQry);
            }
        }
    }

    public static void failRepairs(TimeUUID id, String keyspaceName, String[] cfnames, Throwable t)
    {
        for (String cfname : cfnames)
            failedRepairJob(id, keyspaceName, cfname, t);
    }

    public static void successfulRepairJob(TimeUUID id, String keyspaceName, String cfname)
    {
        String query = "UPDATE %s.%s SET status = '%s', finished_at = to_timestamp(now()) WHERE keyspace_name = '%s' AND columnfamily_name = '%s' AND id = %s";
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, REPAIR_HISTORY,
                                        RepairState.SUCCESS.toString(),
                                        keyspaceName,
                                        cfname,
                                        id.toString());
        processSilent(fmtQuery);
    }

    public static void failedRepairJob(TimeUUID id, String keyspaceName, String cfname, Throwable t)
    {
        String query = "UPDATE %s.%s SET status = '%s', finished_at = to_timestamp(now()), exception_message=?, exception_stacktrace=? WHERE keyspace_name = '%s' AND columnfamily_name = '%s' AND id = %s";
        StringWriter sw = new StringWriter();
        PrintWriter pw = new PrintWriter(sw);
        t.printStackTrace(pw);
        String fmtQry = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, REPAIR_HISTORY,
                                      RepairState.FAILED.toString(),
                                      keyspaceName,
                                      cfname,
                                      id.toString());
        String message = t.getMessage();
        if (message == null)
            message = t.getClass().getName();
        processSilent(fmtQry, message, sw.toString());
    }

    public static void startViewBuild(String keyspace, String view, UUID hostId)
    {
        String query = "INSERT INTO %s.%s (keyspace_name, view_name, host_id, status) VALUES (?, ?, ?, ?)";
        QueryProcessor.process(format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, VIEW_BUILD_STATUS),
                               ConsistencyLevel.ONE,
                               Lists.newArrayList(bytes(keyspace),
                                                  bytes(view),
                                                  bytes(hostId),
                                                  bytes(BuildStatus.STARTED.toString())));
    }

    public static void successfulViewBuild(String keyspace, String view, UUID hostId)
    {
        String query = "UPDATE %s.%s SET status = ? WHERE keyspace_name = ? AND view_name = ? AND host_id = ?";
        QueryProcessor.process(format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, VIEW_BUILD_STATUS),
                               ConsistencyLevel.ONE,
                               Lists.newArrayList(bytes(BuildStatus.SUCCESS.toString()),
                                                  bytes(keyspace),
                                                  bytes(view),
                                                  bytes(hostId)));
    }

    public static Map<UUID, String> viewStatus(String keyspace, String view)
    {
        String query = "SELECT host_id, status FROM %s.%s WHERE keyspace_name = ? AND view_name = ?";
        UntypedResultSet results;
        try
        {
            results = QueryProcessor.execute(format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, VIEW_BUILD_STATUS),
                                             ConsistencyLevel.ONE,
                                             keyspace,
                                             view);
        }
        catch (Exception e)
        {
            return Collections.emptyMap();
        }


        Map<UUID, String> status = new HashMap<>();
        for (UntypedResultSet.Row row : results)
        {
            status.put(row.getUUID("host_id"), row.getString("status"));
        }
        return status;
    }

    public static void setViewRemoved(String keyspaceName, String viewName)
    {
        String buildReq = "DELETE FROM %s.%s WHERE keyspace_name = ? AND view_name = ?";
        QueryProcessor.executeInternal(format(buildReq, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, VIEW_BUILD_STATUS), keyspaceName, viewName);
        forceBlockingFlush(VIEW_BUILD_STATUS, ColumnFamilyStore.FlushReason.INTERNALLY_FORCED);
    }

    /**
     * The statuses of one node's indexes, together with the partition version they were read with.
     */
    public static final class NodeIndexStatuses
    {
        @Nullable
        public final UUID version;
        public final Map<String, Index.Status> statuses;

        public NodeIndexStatuses(@Nullable UUID version, Map<String, Index.Status> statuses)
        {
            this.version = version;
            this.statuses = Collections.unmodifiableMap(statuses);
        }
    }

    /**
     * Writes the status of one local index and bumps the version of the node's partition.
     *
     * @throws RequestExecutionException if the write fails at both QUORUM and ONE
     */
    public static void updateIndexStatus(NodeId nodeId, String keyspace, String index, Index.Status status)
    {
        String query = format("UPDATE %s.%s SET status = ?, version = now() WHERE node_id = ? AND keyspace_name = ? AND index_name = ?",
                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, INDEX_BUILD_STATUS);
        executeWithFallback(query, status.toString(), nodeId.id(), keyspace, index);
    }

    /**
     * Deletes the status row of one local index and bumps the version of the node's partition in the same
     * single-partition batch.
     *
     * @throws RequestExecutionException if the write fails at both QUORUM and ONE
     */
    public static void setIndexRemoved(NodeId nodeId, String keyspace, String index)
    {
        String query = format("BEGIN UNLOGGED BATCH " +
                              "DELETE FROM %1$s.%2$s WHERE node_id = ? AND keyspace_name = ? AND index_name = ?; " +
                              "UPDATE %1$s.%2$s SET version = now() WHERE node_id = ?; " +
                              "APPLY BATCH",
                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, INDEX_BUILD_STATUS);
        executeWithFallback(query, nodeId.id(), keyspace, index, nodeId.id());
    }

    /**
     * Deletes the whole partition of a node that has left the cluster.
     *
     * @throws RequestExecutionException if the write fails at both QUORUM and ONE
     */
    public static void removeNodeIndexStatuses(NodeId nodeId)
    {
        String query = format("DELETE FROM %s.%s WHERE node_id = ?", SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, INDEX_BUILD_STATUS);
        executeWithFallback(query, nodeId.id());
    }

    /**
     * Reads every row of the index status table. Returns an empty map if the read fails or is interrupted.
     */
    public static Map<NodeId, Map<String, Index.Status>> allIndexStatuses()
    {
        try
        {
            Map<NodeId, Map<String, Index.Status>> statuses = new HashMap<>();
            readAllIndexStatuses().forEach((nodeId, node) -> statuses.put(nodeId, node.statuses));
            return statuses;
        }
        catch (UncheckedInterruptedException e)
        {
            Thread.currentThread().interrupt();
            return Collections.emptyMap();
        }
        catch (Exception e)
        {
            logger.warn("Unable to load index statuses from system table: {}", e.getMessage());
            return Collections.emptyMap();
        }
    }

    /**
     * Reads every row of the index status table, grouped by node. Each node's version is the one returned with that
     * node's first row, so it is never newer than the rows read with it.
     *
     * @throws RequestExecutionException if the read fails at both QUORUM and ONE
     */
    public static Map<NodeId, NodeIndexStatuses> readAllIndexStatuses()
    {
        String query = format("SELECT node_id, keyspace_name, index_name, status, version FROM %s.%s",
                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, INDEX_BUILD_STATUS);
        Map<NodeId, UUID> versions = new HashMap<>();
        Map<NodeId, Map<String, Index.Status>> statuses = new HashMap<>();
        for (UntypedResultSet.Row row : executeWithFallback(query))
        {
            NodeId nodeId = new NodeId(row.getInt("node_id"));
            if (!versions.containsKey(nodeId))
                versions.put(nodeId, row.has("version") ? row.getUUID("version") : null);
            Map<String, Index.Status> nodeStatuses = statuses.computeIfAbsent(nodeId, k -> new HashMap<>());
            addStatus(row, nodeStatuses);
        }

        Map<NodeId, NodeIndexStatuses> result = new HashMap<>();
        statuses.forEach((nodeId, nodeStatuses) -> result.put(nodeId, new NodeIndexStatuses(versions.get(nodeId), nodeStatuses)));
        return result;
    }

    /**
     * Reads the partition version of every node in the index status table.
     *
     * @throws RequestExecutionException if the read fails at both QUORUM and ONE
     */
    public static Map<NodeId, UUID> readIndexStatusVersions()
    {
        String query = format("SELECT DISTINCT node_id, version FROM %s.%s",
                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, INDEX_BUILD_STATUS);
        Map<NodeId, UUID> versions = new HashMap<>();
        for (UntypedResultSet.Row row : executeWithFallback(query))
            versions.put(new NodeId(row.getInt("node_id")), row.has("version") ? row.getUUID("version") : null);
        return versions;
    }

    /**
     * Reads one node's partition of the index status table.
     *
     * @throws RequestExecutionException if the read fails at both QUORUM and ONE
     */
    public static NodeIndexStatuses readNodeIndexStatuses(NodeId nodeId)
    {
        String query = format("SELECT keyspace_name, index_name, status, version FROM %s.%s WHERE node_id = ?",
                              SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, INDEX_BUILD_STATUS);
        UUID version = null;
        boolean first = true;
        Map<String, Index.Status> statuses = new HashMap<>();
        for (UntypedResultSet.Row row : executeWithFallback(query, nodeId.id()))
        {
            if (first)
            {
                version = row.has("version") ? row.getUUID("version") : null;
                first = false;
            }
            addStatus(row, statuses);
        }
        return new NodeIndexStatuses(version, statuses);
    }

    private static void addStatus(UntypedResultSet.Row row, Map<String, Index.Status> statuses)
    {
        // A partition with only its static version returns one row with null clustering columns.
        if (!row.has("keyspace_name") || !row.has("index_name") || !row.has("status"))
            return;

        String identifier = row.getString("keyspace_name") + '.' + row.getString("index_name");
        try
        {
            statuses.put(identifier, Index.Status.valueOf(row.getString("status")));
        }
        catch (IllegalArgumentException e)
        {
            logger.debug("Ignoring unknown index status {} for {}", row.getString("status"), identifier);
        }
    }

    private static UntypedResultSet executeWithFallback(String query, Object... values)
    {
        try
        {
            return QueryProcessor.execute(query, ConsistencyLevel.QUORUM, values);
        }
        catch (UncheckedInterruptedException e)
        {
            throw e;
        }
        catch (Exception e)
        {
            logger.debug("Index status query failed at QUORUM, retrying at ONE: {}", e.getMessage());
            return QueryProcessor.execute(query, ConsistencyLevel.ONE, values);
        }
    }

    /**
     * Stores a compression dictionary for a given keyspace and table in the distributed system keyspace.
     *
     * @param keyspaceName the keyspace name to associate with the dictionary
     * @param tableName the table name to associate with the dictionary
     * @param tableId the unique id of a table to associate with the dictionary
     * @param dictionary the compression dictionary to store
     * @throws RequestExecutionException when the dictionary can not be stored, e.g. when a quorum of replicas is not available
     */
    public static void storeCompressionDictionary(String keyspaceName,
                                                  String tableName,
                                                  String tableId,
                                                  CompressionDictionary dictionary)
    {
        byte[] dict = dictionary.rawDictionary();
        String query = "INSERT INTO %s.%s (keyspace_name, table_name, table_id, kind, dict_id, dict, dict_length, dict_checksum, created_at) VALUES ('%s', '%s', '%s', '%s', %s, ?, %s, %s, ?)";
        String fmtQuery = format(query,
                                 SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                 COMPRESSION_DICTIONARIES,
                                 keyspaceName,
                                 tableName,
                                 tableId,
                                 dictionary.kind(),
                                 dictionary.dictId().id,
                                 dict.length,
                                 dictionary.checksum());
        QueryProcessor.process(fmtQuery, ConsistencyLevel.QUORUM,
                               List.of(ByteBuffer.wrap(dict), ByteBufferUtil.bytes(dictionary.createdAt().toEpochMilli())));
    }

    /**
     * Retrieves the latest compression dictionary for a given keyspace and table.
     *
     * @param keyspaceName the keyspace name to retrieve the dictionary for
     * @param tableName the table name to retrieve the dictionary for
     * @param tableId the id of the table to retrieve the dictionary for
     * @return the latest compression dictionary for the specified keyspace and table,
     *         or null if no dictionary exists or if an error occurs during retrieval
     */
    @Nullable
    public static CompressionDictionary retrieveLatestCompressionDictionary(String keyspaceName, String tableName, String tableId)
    {
        String query = "SELECT kind, dict_id, dict, dict_length, dict_checksum, created_at FROM %s.%s WHERE keyspace_name='%s' AND table_name='%s' AND table_id='%s' LIMIT 1";
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, COMPRESSION_DICTIONARIES, keyspaceName, tableName, tableId);
        try
        {
            // On startup, a table schedules this read when it opens, and it can run before this keyspace opens, more likely
            // with a low value of compression_dictionary_refresh_initial_delay. Its instance is published only after all its
            // tables opened, until then Keyspace.open fails on an assertion, which is an Error the callers would not handle.
            if (Schema.instance.getKeyspaceInstance(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME) == null)
            {
                logger.warn("Could not read the latest compression dictionary for {}.{}: keyspace {} is not loaded yet",
                            keyspaceName, tableName, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME);
                return null;
            }

            UntypedResultSet result = QueryProcessor.execute(fmtQuery, ConsistencyLevel.QUORUM);
            // No row means this table has no dictionary stored, which is an ordinary state and not a read
            // failure. It must not reach the catch below: one() throws on an empty result, so the warning
            // would fire on every call for every such table, drowning out the failures it exists to surface.
            if (result.isEmpty())
                return null;
            return CompressionDictionary.createFromRow(result.one());
        }
        catch (Exception e)
        {
            // Never swallow this silently: callers treat null as "no dictionary" and carry on with a stale
            // one, so an unavailable replica would otherwise look identical to a table that has none.
            logger.warn("Could not read the latest compression dictionary for {}.{}", keyspaceName, tableName, e);
            return null;
        }
    }

    /**
     * Retrieves the latest compression dictionary for a given keyspace and table
     * backed by {@link LightweightCompressionDictionary} object.
     *
     * @param keyspaceName the keyspace name to retrieve the dictionary for
     * @param tableName the table name to retrieve the dictionary for
     * @param tableId the table id to retrieve the dictionary for
     * @return the latest compression dictionary for the specified keyspace and table,
     *         or null if no dictionary exists or if an error occurs during retrieval
     */
    @Nullable
    public static LightweightCompressionDictionary retrieveLightweightLatestCompressionDictionary(String keyspaceName, String tableName, String tableId)
    {
        String query = "SELECT keyspace_name, table_name, table_id, kind, dict_id, dict_checksum, dict_length, created_at FROM %s.%s WHERE keyspace_name='%s' AND table_name='%s' AND table_id='%s' LIMIT 1";
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, COMPRESSION_DICTIONARIES, keyspaceName, tableName, tableId);
        try
        {
            UntypedResultSet result = QueryProcessor.execute(fmtQuery, ConsistencyLevel.QUORUM);
            if (result.isEmpty())
                return null;
            return CompressionDictionary.createFromRowLightweight(result.one());
        }
        catch (Exception e)
        {
            logger.warn("Could not read the latest compression dictionary metadata for {}.{}", keyspaceName, tableName, e);
            return null;
        }
    }

    /**
     * Retrieves a specific compression dictionary for a given keyspace and table
     * backed by {@link LightweightCompressionDictionary} object.
     *
     * @param keyspaceName the keyspace name to retrieve the dictionary for
     * @param tableName the table name to retrieve the dictionary for
     * @param tableId the table id to retrieve the dictionary for
     * @param dictionaryId the dictionary id to retrieve the dictionary for
     * @return the compression dictionary identified by the specified keyspace, table and dictionaryId,
     *         or null if no dictionary exists or if an error occurs during retrieval
     */
    @Nullable
    public static CompressionDictionary retrieveCompressionDictionary(String keyspaceName, String tableName, String tableId, long dictionaryId)
    {
        String query = "SELECT kind, dict_id, dict, dict_length, dict_checksum, created_at FROM %s.%s WHERE keyspace_name='%s' AND table_name='%s' AND table_id='%s' AND dict_id=%s";
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, COMPRESSION_DICTIONARIES, keyspaceName, tableName, tableId, dictionaryId);
        try
        {
            // On startup, a table schedules this read when it opens, and it can run before this keyspace opens, more likely
            // with a low value of compression_dictionary_refresh_initial_delay. Its instance is published only after all its
            // tables opened, until then Keyspace.open fails on an assertion, which is an Error the callers would not handle.
            if (Schema.instance.getKeyspaceInstance(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME) == null)
            {
                logger.warn("Could not read compression dictionary {} for {}.{}: keyspace {} is not loaded yet",
                            dictionaryId, keyspaceName, tableName, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME);
                return null;
            }

            UntypedResultSet result = QueryProcessor.execute(fmtQuery, ConsistencyLevel.QUORUM);
            if (result.isEmpty())
                return null;
            return CompressionDictionary.createFromRow(result.one());
        }
        catch (Exception e)
        {
            logger.warn("Could not read compression dictionary {} for {}.{}", dictionaryId, keyspaceName, tableName, e);
            return null;
        }
    }

    /**
     * Retrieves all dictionaries for a given keyspace and table.
     *
     * @param keyspaceName the keyspace name to retrieve the dictionary for
     * @param tableName the table name to retrieve the dictionary for
     * @param tableId the table id to retrieve the dictionary for
     * @return the compression dictionaries identified by the specified keyspace and table,
     *         empty list if no dictionary exists or null if an error occurs during retrieval
     */
    @Nullable
    public static List<LightweightCompressionDictionary> retrieveLightweightCompressionDictionaries(String keyspaceName, String tableName, String tableId)
    {
        String query = "SELECT keyspace_name, table_name, table_id, kind, dict_id, dict_length, dict_checksum, created_at FROM %s.%s WHERE keyspace_name='%s' AND table_name='%s' AND table_id='%s'";
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, COMPRESSION_DICTIONARIES, keyspaceName, tableName, tableId);
        return retrieveLightweightCompressionDictionariesInternal(fmtQuery);
    }

    /**
     * Retrieves all compression dictionaries in a lightweight form.
     *
     * @return all compression dictionaries, lightweight form, empty list if no dictionary exists
     *         or null if an error occurs during retrieval
     */
    @Nullable
    public static List<LightweightCompressionDictionary> retrieveLightweightCompressionDictionaries()
    {
        String query = "SELECT keyspace_name, table_name, table_id, kind, dict_id, dict_length, dict_checksum, created_at FROM %s.%s";
        String fmtQuery = format(query, SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, COMPRESSION_DICTIONARIES);
        return retrieveLightweightCompressionDictionariesInternal(fmtQuery);
    }

    /**
     * Retrieves all orphaned compression dictionaries in a lightweight form.
     *
     * @return all orphaned compression dictionaries, lightweight form, empty list if no dictionary exists
     *         or null if an error occurs during retrieval
     */
    public static List<LightweightCompressionDictionary> retrieveOrphanedLightweightCompressionDictionaries()
    {
        List<LightweightCompressionDictionary> dicts = SystemDistributedKeyspace.retrieveLightweightCompressionDictionaries();
        if (dicts == null || dicts.isEmpty())
            return List.of();

        List<LightweightCompressionDictionary> orphaned = new ArrayList<>();
        for (LightweightCompressionDictionary dict : dicts)
        {
            TableMetadata tableMetadata = ClusterMetadata.current().schema.getTableMetadata(dict.keyspaceName, dict.tableName);
            if (tableMetadata == null || !tableMetadata.id.toLongString().equals(dict.tableId))
                orphaned.add(dict);
        }

        return orphaned;
    }

    /**
     * Removes all orphaned compression dictionaries.
     */
    public static void clearOrphanedCompressionDictionaries()
    {
        for (LightweightCompressionDictionary orphanedDict : SystemDistributedKeyspace.retrieveOrphanedLightweightCompressionDictionaries())
        {
            try
            {
                QueryProcessor.execute(String.format("DELETE FROM %s.%s WHERE keyspace_name='%s' AND table_name='%s' AND table_id='%s' AND dict_id=%s",
                                                     SchemaConstants.DISTRIBUTED_KEYSPACE_NAME,
                                                     SystemDistributedKeyspace.COMPRESSION_DICTIONARIES,
                                                     orphanedDict.keyspaceName,
                                                     orphanedDict.tableName,
                                                     orphanedDict.tableId,
                                                     orphanedDict.dictId.id),
                                       ConsistencyLevel.QUORUM);
            }
            catch (Exception e)
            {
                logger.error("Unable to delete orphaned compression dictionary: {}, Reason: {}",
                             orphanedDict.toString(),
                             e.getMessage());
            }
        }
    }

    private static List<LightweightCompressionDictionary> retrieveLightweightCompressionDictionariesInternal(String query)
    {
        try
        {
            UntypedResultSet result = QueryProcessor.execute(query, ConsistencyLevel.QUORUM);
            if (result.isEmpty())
                return Collections.emptyList();
            List<LightweightCompressionDictionary> dictionaries = new ArrayList<>();
            Iterator<UntypedResultSet.Row> iterator = result.iterator();
            while (iterator.hasNext())
            {
                dictionaries.add(CompressionDictionary.createFromRowLightweight(iterator.next()));
            }

            return dictionaries;
        }
        catch (Exception e)
        {
            return null;
        }
    }

    private static void processSilent(String fmtQry, String... values)
    {
        noThrow(fmtQry, () -> {
            List<ByteBuffer> valueList = new ArrayList<>(values.length);
            for (String v : values)
            {
                valueList.add(bytes(v));
            }
            QueryProcessor.process(fmtQry, ConsistencyLevel.ANY, valueList);
        });
    }

    private static void noThrow(String fmtQry, Runnable queryExec)
    {
        try
        {
            queryExec.run();
        }
        catch (Throwable t)
        {
            logger.error("Error executing query " + fmtQry, t);
        }
    }

    public static void forceBlockingFlush(String table, ColumnFamilyStore.FlushReason reason)
    {
        if (!DatabaseDescriptor.isUnsafeSystem())
            FBUtilities.waitOnFuture(Keyspace.open(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME)
                                             .getColumnFamilyStore(table)
                                             .forceFlush(reason));
    }

    private enum RepairState
    {
        STARTED, SUCCESS, FAILED
    }

    private enum BuildStatus
    {
        UNKNOWN, STARTED, SUCCESS
    }
}
