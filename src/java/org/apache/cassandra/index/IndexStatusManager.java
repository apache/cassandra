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

package org.apache.cassandra.index;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.GuardedBy;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestExecutionException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SystemDistributedKeyspace;
import org.apache.cassandra.schema.SystemDistributedKeyspace.NodeIndexStatuses;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.ExecutorUtils;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JsonUtils;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static com.google.common.base.Preconditions.checkState;
import static org.apache.cassandra.concurrent.ExecutorFactory.Global.executorFactory;

/**
 * Tracks the status of every index on every node.
 * <p>
 * Once every node is on 6.0 or later and the CMS is initialized, each node writes its own index statuses to one
 * partition of the {@code system_distributed.index_build_status} table, and every node polls that table. A poll reads
 * the static version of each partition and re-reads only the partitions whose version changed. Lookups read an
 * in-memory snapshot and never do I/O.
 * <p>
 * Before that, status is exchanged through the {@link Gossiper} instead, and peer status changes are received via the
 * {@link StorageService}. A node switches to the table on its first poll cycle after both conditions hold. It
 * republishes its own statuses there, and from then on ignores index status gossip.
 * <p>
 * All table I/O and outgoing gossip updates run on a single sequential executor, never on the caller's thread.
 */
public class IndexStatusManager
{
    private static final Logger logger = LoggerFactory.getLogger(IndexStatusManager.class);

    public static final IndexStatusManager instance = new IndexStatusManager();

    private static final int MAX_GOSSIP_VALUE_SIZE = 65535;

    private static final long INITIAL_LOAD_TIMEOUT_SECONDS = 60;

    private volatile ScheduledFuture<?> pollFuture;

    private final AtomicBoolean pollCycleQueued = new AtomicBoolean();

    // runs all index status I/O asynchronously, to avoid deadlock on SIM and to keep it off the callers' locks
    private final ExecutorPlus statusPropagationExecutor = executorFactory().withJmxInternal().sequential("StatusPropagationExecutor");

    /**
     * Per-node index statuses keyed by "keyspace.index", including this node's own. Peer maps are immutable.
     */
    public final Map<NodeId, Map<String, Index.Status>> peerIndexStatus = new ConcurrentHashMap<>();

    private volatile boolean tablesMode = false;

    // The fields below are only accessed on statusPropagationExecutor.
    private final Map<NodeId, UUID> peerVersions = new HashMap<>();
    private final Map<String, Index.Status> pendingWrites = new HashMap<>();
    private boolean initialized = false;
    private boolean tableRepublishNeeded = true;


    // Local statuses set before this node had a NodeId
    @GuardedBy("this")
    private final Map<String, Index.Status> pendingLocalStatuses = new HashMap<>();

    private IndexStatusManager() {}

    /**
     * Remove endpoints whose indexes are not queryable for the specified {@link Index.QueryPlan}.
     *
     * @param liveEndpoints current live endpoints where non-queryable endpoints will be removed
     * @param keyspace to be queried
     * @param indexQueryPlan index query plan used in the read command
     * @param level consistency level of read command
     */
    public <E extends Endpoints<E>> E filterForQuery(E liveEndpoints, Keyspace keyspace, Index.QueryPlan indexQueryPlan, ConsistencyLevel level)
    {
        // UNKNOWN states are transient/rare; only a few replicas should have this state at any time. See CASSANDRA-19400
        Set<Replica> queryableNonSucceeded = new HashSet<>(4);
        Map<InetAddressAndPort, Index.Status> indexStatusMap = new HashMap<>();

        E queryableEndpoints = liveEndpoints.filter(replica -> {

            boolean allBuilt = true;
            for (Index index : indexQueryPlan.getIndexes())
            {
                Index.Status status = getIndexStatus(replica.endpoint(), keyspace.getName(), index.getIndexMetadata().name);
                if (!index.isQueryable(status))
                {
                    indexStatusMap.put(replica.endpoint(), status);
                    return false;
                }

                if (status != Index.Status.BUILD_SUCCEEDED)
                    allBuilt = false;
            }

            if (!allBuilt)
                queryableNonSucceeded.add(replica);

            return true;
        });

        // deprioritize replicas with queryable but non-succeeded indexes
        if (!queryableNonSucceeded.isEmpty() && queryableNonSucceeded.size() != queryableEndpoints.size())
            queryableEndpoints = queryableEndpoints.sorted(Comparator.comparingInt(e -> queryableNonSucceeded.contains(e) ? 1 : -1));

        int initial = liveEndpoints.size();
        int filtered = queryableEndpoints.size();

        // Throw ReadFailureException if read request cannot satisfy Consistency Level due to non-queryable indexes.
        // It is to provide a better UX, compared to throwing UnavailableException when the nodes are actually alive.
        if (initial != filtered)
        {
            int required = level.blockFor(keyspace.getReplicationStrategy());
            if (required <= initial && required > filtered)
            {
                Map<InetAddressAndPort, RequestFailureReason> failureReasons = new HashMap<>();
                liveEndpoints.without(queryableEndpoints.endpoints())
                             .forEach(replica -> {
                                 Index.Status status = indexStatusMap.get(replica.endpoint());
                                 if (status == Index.Status.FULL_REBUILD_STARTED)
                                     failureReasons.put(replica.endpoint(), RequestFailureReason.INDEX_BUILD_IN_PROGRESS);
                                 else
                                     failureReasons.put(replica.endpoint(), RequestFailureReason.INDEX_NOT_AVAILABLE);
                             });

                throw new ReadFailureException(level, filtered, required, false, failureReasons);
            }
        }

        return queryableEndpoints;
    }

    /**
     * Receives a peer's full index status map from gossip. Ignored once this node reads peer status from the table.
     *
     * @param endpoint the {@link InetAddressAndPort} the index status map is coming from
     * @param versionedValue the {@link VersionedValue} containing the index status map
     */
    public synchronized void receivePeerIndexStatus(InetAddressAndPort endpoint, VersionedValue versionedValue)
    {
        try
        {
            if (versionedValue == null)
                return;
            if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
                return;
            // Once this node reads peer status from the table, gossip can only be older, e.g. relayed from before the switch.
            if (tablesMode)
                return;

            NodeId nodeId = ClusterMetadata.current().directory.peerId(endpoint);

            if (nodeId == null)
            {
                logger.warn("Ignoring index status from unknown endpoint {}",  endpoint);
                return;
            }

            Map<String, Index.Status> indexStatusMap = Collections.unmodifiableMap(statusMapFromString(versionedValue));
            Map<String, Index.Status> oldStatus = peerIndexStatus.put(nodeId, indexStatusMap);
            Map<String, Index.Status> updated = updatedIndexStatuses(oldStatus, indexStatusMap);
            Set<String> removed = removedIndexStatuses(oldStatus, indexStatusMap);
            if (!updated.isEmpty() || !removed.isEmpty())
                logger.debug("Received index status for peer {}:\n    Updated: {}\n    Removed: {}",
                             endpoint, updated, removed);
        }
        catch (Exception e)
        {
            logger.error("Unable to parse index status: {}", e.getMessage());
        }
    }

    private Map<String, Index.Status> statusMapFromString(VersionedValue versionedValue)
    {
        Map<String, Object> peerStatus = JsonUtils.fromJsonMap(versionedValue.value);
        Map<String, Index.Status> indexStatusMap = new HashMap<>();

        for (Map.Entry<String, Object> endpointStatus : peerStatus.entrySet())
        {
            String keyspaceOrIndex = endpointStatus.getKey();
            Object keyspaceOrIndexStatus = endpointStatus.getValue();

            if (keyspaceOrIndexStatus instanceof String)
            {
                // This is the legacy format: (fully qualified index name -> enum string)
                Index.Status status = Index.Status.valueOf(keyspaceOrIndexStatus.toString());
                indexStatusMap.put(keyspaceOrIndex, status);
            }
            else if (keyspaceOrIndexStatus instanceof Map)
            {
                // This is the new format. (keyspace -> (index -> numeric enum code)) 
                @SuppressWarnings("unchecked") 
                Map<String, Integer> keyspaceIndexStatusMap = (Map<String, Integer>) keyspaceOrIndexStatus;

                for (Map.Entry<String, Integer> indexStatus : keyspaceIndexStatusMap.entrySet())
                {
                    Index.Status status = Index.Status.fromCode(indexStatus.getValue());
                    indexStatusMap.put(identifier(keyspaceOrIndex, indexStatus.getKey()), status);
                }
            }
            else
            {
                throw new MarshalException("Invalid index status format: " + endpointStatus);
            }
        }
        return indexStatusMap;
    }

    /**
     * Records a change to a local index's status. Once the cluster uses the table, the change is written to this node's
     * partition of it. Before that, the whole local map is gossiped.
     *
     * @param keyspace the keyspace name for the index
     * @param index the index name
     * @param status the new {@link Index.Status}
     */
    public synchronized void propagateLocalIndexStatus(String keyspace, String index, Index.Status status)
    {
        try
        {
            String keyspaceIndex = identifier(keyspace, index);
            ClusterMetadata metadata = ClusterMetadata.currentNullable();
            NodeId localNodeId = metadata == null ? NodeId.UNREGISTERED : metadata.myNodeId();
            if (localNodeId == NodeId.UNREGISTERED)
            {
                // Keep the status until this node has an id. The next poll cycle publishes it.
                if (status == Index.Status.DROPPED)
                    pendingLocalStatuses.remove(keyspaceIndex);
                else
                    pendingLocalStatuses.put(keyspaceIndex, status);
                return;
            }

            // Statuses set before this node had an id are older than this one, so apply them first.
            Map<String, Index.Status> statusMap = adoptPendingLocalStatuses(localNodeId);
            Index.Status previous = status == Index.Status.DROPPED ? statusMap.remove(keyspaceIndex)
                                                                   : statusMap.put(keyspaceIndex, status);
            if (shouldWriteToIndexTables(metadata))
            {
                // Drops are always written, since a row may exist from before this node restarted.
                if (status == Index.Status.DROPPED || previous != status)
                    statusPropagationExecutor.submit(() -> writeLocalStatus(keyspace, index, status));
                return;
            }

            if (Gossiper.instance.isEnabled())
                publishLocalIndexStatus(statusMap);
        }
        catch (Exception e)
        {
            logger.warn("Unable to propagate index status", e);
        }
    }

    public synchronized void republishLocalIndexStatus()
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        // Once the cluster uses the table, it is no longer necessary to gossip statuses.
        if (shouldWriteToIndexTables(metadata))
            return;

        Map<String, Index.Status> statusMap = peerIndexStatus.get(metadata.myNodeId());
        if (statusMap != null)
            publishLocalIndexStatus(statusMap);
    }

    private void publishLocalIndexStatus(Map<String, Index.Status> statusMap)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        checkState(!shouldWriteToIndexTables(metadata), "Index statuses are not gossiped once the cluster uses the index status table");

        // Versions 5.0.0 through 5.0.2 use a much more bloated format that duplicates keyspace names
        // and writes full status names instead of their numeric codes. If the minimum cluster version is
        // unknown or one of those 3 versions, continue to propagate the old format.
        CassandraVersion minVersion = metadata.directory.clusterMinVersion.cassandraVersion;
        String newSerializedStatusMap = shouldWriteLegacyStatusFormat(minVersion) ? JsonUtils.writeAsJsonString(statusMap)
                                                                                  : toSerializedFormat(statusMap);

        byte[] utf8Bytes = newSerializedStatusMap.getBytes(StandardCharsets.UTF_8);
        if (utf8Bytes.length > MAX_GOSSIP_VALUE_SIZE)
        {
            logger.error("Index status gossip payload size ({} bytes) exceeds limit ({} bytes), please consider removing unwanted indexes.",
                         utf8Bytes.length, MAX_GOSSIP_VALUE_SIZE);
            return;
        }

        if (utf8Bytes.length > MAX_GOSSIP_VALUE_SIZE * 0.8)
            logger.warn("Index status gossip payload size ({} bytes) approaching the limit ({} bytes), please consider removing unwanted indexes.",
                        utf8Bytes.length, MAX_GOSSIP_VALUE_SIZE);

        statusPropagationExecutor.submit(() -> {
            // schedule gossiper update asynchronously to avoid potential deadlock when another thread is holding
            // gossiper taskLock.
            VersionedValue value = StorageService.instance.valueFactory.indexStatus(newSerializedStatusMap);
            Gossiper.instance.addLocalApplicationState(ApplicationState.INDEX_STATUS, value);
        });
    }

    private static boolean shouldWriteLegacyStatusFormat(CassandraVersion minVersion)
    {
        if (DatabaseDescriptor.getForceOptimizedIndexStatusFormat())
            return false;

        return minVersion == null || (minVersion.major == 5 && minVersion.minor == 0 && minVersion.patch < 3);
    }

    private static boolean shouldWriteToIndexTables(ClusterMetadata metadata)
    {
        // Before CMS initialization, each node numbers the cluster from its own gossip view.
        return ClusterMetadataService.state(metadata) != ClusterMetadataService.State.GOSSIP &&
               shouldWriteToIndexTables(metadata.directory.clusterMinVersion.cassandraVersion);
    }

    private static boolean shouldWriteToIndexTables(CassandraVersion minVersion)
    {
        return minVersion != null && (minVersion.major >= 6);
    }

    @VisibleForTesting
    static boolean shouldWriteToIndexTablesForTesting(CassandraVersion minVersion)
    {
        return shouldWriteToIndexTables(minVersion);
    }

    /**
     * Serializes as a JSON string the status of the indexes in the provided map.
     * <p> 
     * For example, the map...
     * <pre>
     * {
     *     ks1.cf1_idx1=FULL_REBUILD_STARTED,
     *     ks1.cf1_idx2=FULL_REBUILD_STARTED,
     *     system.PaxosUncommittedIndex=BUILD_SUCCEEDED
     * }
     * </pre>
     * ...will be converted to the string...
     * <pre>
     * {
     *     "system": {"PaxosUncommittedIndex": 3},
     *     "ks1": {"cf1_idx1": 1, "cf1_idx2": 1}
     * }
     * </pre>
     */
    public static String toSerializedFormat(Map<String, Index.Status> indexStatusMap)
    {
        Map<String, Map<String, Integer>> serialized = new HashMap<>();

        for (Map.Entry<String, Index.Status> e : indexStatusMap.entrySet())
        {
            String[] keyspaceAndIndex = e.getKey().split("\\.");
            serialized.computeIfAbsent(keyspaceAndIndex[0], ignore -> new HashMap<>())
                      .put(keyspaceAndIndex[1], e.getValue().code);
        }

        return JsonUtils.writeAsJsonString(serialized);
    }

    @VisibleForTesting
    public Index.Status getIndexStatus(InetAddressAndPort peer, String keyspace, String index)
    {
        NodeId nodeId = ClusterMetadata.current().directory.peerId(peer);
        if (nodeId == null)
            return Index.Status.UNKNOWN;
        Map<String, Index.Status> statuses = peerIndexStatus.get(nodeId);
        if (statuses == null)
            return Index.Status.UNKNOWN;
        return statuses.getOrDefault(identifier(keyspace, index), Index.Status.UNKNOWN);
    }

    /**
     * Returns the names of indexes that are present in oldStatus but absent in newStatus.
     */
    private @Nonnull Set<String> removedIndexStatuses(@Nullable Map<String, Index.Status> oldStatus,
                                                      @Nonnull Map<String, Index.Status> newStatus)
    {
        if (oldStatus == null)
            return Collections.emptySet();
        Set<String> result = new HashSet<>(oldStatus.keySet());
        result.removeAll(newStatus.keySet());
        return result;
    }

    /**
     * Returns a new map containing only the entries from newStatus that differ from corresponding entries in oldStatus.
     */
    private @Nonnull Map<String, Index.Status> updatedIndexStatuses(@Nullable Map<String, Index.Status> oldStatus,
                                                                    @Nonnull Map<String, Index.Status> newStatus)
    {
        Map<String, Index.Status> delta = new HashMap<>();
        for (Map.Entry<String, Index.Status> e : newStatus.entrySet())
        {
            if (oldStatus == null || e.getValue() != oldStatus.get(e.getKey()))
                delta.put(e.getKey(), e.getValue());
        }
        return delta;
    }

    private String identifier(String keyspace, String index)
    {
        return keyspace + '.' + index;
    }


    /**
     * Runs the first poll cycle and schedules the rest. Once the cluster uses the table, the first cycle loads peer
     * statuses from it and republishes this node's own. Before that, it gossips statuses set before this node had an
     * id. Called once this node is registered. Waits a bounded time for the first cycle, then lets it finish in the
     * background.
     */
    public void start()
    {
        Future<?> initialLoad = statusPropagationExecutor.submit(this::runPollCycle);

        long intervalSeconds = DatabaseDescriptor.getIndexStatusPollIntervalSeconds();
        pollFuture = ScheduledExecutors.scheduledTasks.scheduleWithFixedDelay(this::schedulePollCycle,
                                                                              intervalSeconds,
                                                                              intervalSeconds,
                                                                              TimeUnit.SECONDS);
        try
        {
            initialLoad.get(INITIAL_LOAD_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        catch (TimeoutException e)
        {
            logger.warn("Loading index statuses did not finish within {}s, continuing in the background", INITIAL_LOAD_TIMEOUT_SECONDS);
        }
        catch (InterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        catch (ExecutionException e)
        {
            logger.warn("Unable to load index statuses", e.getCause());
        }
    }

    @VisibleForTesting
    public void pollForTesting()
    {
        try
        {
            statusPropagationExecutor.submit(this::runPollCycle).get(INITIAL_LOAD_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        catch (Exception e)
        {
            throw Throwables.unchecked(e);
        }
    }

    public void shutdownAndWait(long interval, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        ScheduledFuture<?> future = pollFuture;
        if (future != null)
            future.cancel(false);

        ExecutorUtils.shutdownAndWait(interval, unit, statusPropagationExecutor);
    }

    private void schedulePollCycle()
    {
        // A slow poll should not let cycles queue up behind it.
        if (pollCycleQueued.compareAndSet(false, true))
            statusPropagationExecutor.submit(() -> {
                pollCycleQueued.set(false);
                runPollCycle();
            });
    }

    private void runPollCycle()
    {
        ClusterMetadata metadata = ClusterMetadata.currentNullable();
        if (metadata == null)
            return;

        if (!shouldWriteToIndexTables(metadata))
        {
            tablesMode = false;
            // Table mode drains pending statuses in republishToTable(). In gossip mode they have to be gossiped here.
            NodeId localNodeId = metadata.myNodeId();
            if (localNodeId != NodeId.UNREGISTERED)
                gossipPendingLocalStatuses(localNodeId);
            return;
        }

        // Rows are only written on status changes, so switching to the table needs a full republish.
        if (!tablesMode)
        {
            // Under the lock, so an in-flight gossip update finishes before the table load below replaces it.
            synchronized (this)
            {
                tablesMode = true;
            }
            tableRepublishNeeded = true;
        }

        NodeId localNodeId = metadata.myNodeId();
        if (localNodeId != NodeId.UNREGISTERED)
        {
            if (tableRepublishNeeded)
                republishToTable(localNodeId);
            retryPendingWrites();
        }

        poll(localNodeId);
    }

    private void writeLocalStatus(String keyspace, String index, Index.Status status)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        // Nodes older than 6.0 do not have the table, so it is only written once every node uses it.
        checkState(shouldWriteToIndexTables(metadata), "Index statuses are not written to the table before the cluster uses it");

        String keyspaceIndex = identifier(keyspace, index);
        NodeId localNodeId = metadata.myNodeId();
        try
        {
            if (status == Index.Status.DROPPED)
                SystemDistributedKeyspace.setIndexRemoved(localNodeId, keyspace, index);
            else
                SystemDistributedKeyspace.updateIndexStatus(localNodeId, keyspace, index, status);
            pendingWrites.remove(keyspaceIndex);
        }
        catch (UncheckedInterruptedException e)
        {
            pendingWrites.put(keyspaceIndex, status);
            Thread.currentThread().interrupt();
        }
        catch (Exception e)
        {
            logger.warn("Unable to write status {} for index {}, will retry: {}", status, keyspaceIndex, e.getMessage());
            pendingWrites.put(keyspaceIndex, status);
        }
    }

    private void retryPendingWrites()
    {
        for (Map.Entry<String, Index.Status> pending : new ArrayList<>(pendingWrites.entrySet()))
        {
            String keyspaceIndex = pending.getKey();
            int separator = keyspaceIndex.indexOf('.');
            writeLocalStatus(keyspaceIndex.substring(0, separator), keyspaceIndex.substring(separator + 1), pending.getValue());
        }
    }

    private synchronized void gossipPendingLocalStatuses(NodeId localNodeId)
    {
        if (pendingLocalStatuses.isEmpty())
            return;

        Map<String, Index.Status> statusMap = adoptPendingLocalStatuses(localNodeId);
        if (Gossiper.instance.isEnabled())
            publishLocalIndexStatus(statusMap);
    }

    private synchronized Map<String, Index.Status> adoptPendingLocalStatuses(NodeId localNodeId)
    {
        Map<String, Index.Status> statusMap = peerIndexStatus.computeIfAbsent(localNodeId, k -> new ConcurrentHashMap<>());
        statusMap.putAll(pendingLocalStatuses);
        pendingLocalStatuses.clear();
        return statusMap;
    }

    private void republishToTable(NodeId localNodeId)
    {
        Map<String, Index.Status> localStatuses = new HashMap<>(adoptPendingLocalStatuses(localNodeId));

        try
        {
            NodeIndexStatuses stored = SystemDistributedKeyspace.readNodeIndexStatuses(localNodeId);

            // Remove rows for indexes dropped while this node was down. Rows for indexes that still exist but have
            // not reported a status yet are left for their own status change to overwrite.
            for (String keyspaceIndex : stored.statuses.keySet())
            {
                int separator = keyspaceIndex.indexOf('.');
                String keyspace = keyspaceIndex.substring(0, separator);
                String index = keyspaceIndex.substring(separator + 1);
                if (!localStatuses.containsKey(keyspaceIndex) && !indexExists(keyspace, index))
                    SystemDistributedKeyspace.setIndexRemoved(localNodeId, keyspace, index);
            }

            // Write every local status, since the stored copy may have come from a stale replica at ONE.
            for (Map.Entry<String, Index.Status> local : localStatuses.entrySet())
            {
                int separator = local.getKey().indexOf('.');
                SystemDistributedKeyspace.updateIndexStatus(localNodeId, local.getKey().substring(0, separator),
                                                            local.getKey().substring(separator + 1), local.getValue());
            }

            // The republish wrote every live index, which supersedes their failed writes. A failed drop stays pending,
            // since the stored copy may not have shown its row.
            pendingWrites.values().removeIf(status -> status != Index.Status.DROPPED);
            tableRepublishNeeded = false;
        }
        catch (UncheckedInterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        catch (Exception e)
        {
            logger.warn("Unable to republish local index statuses, will retry: {}", e.getMessage());
        }
    }

    private static boolean indexExists(String keyspace, String index)
    {
        KeyspaceMetadata keyspaceMetadata = Schema.instance.getKeyspaceMetadata(keyspace);
        return keyspaceMetadata != null && keyspaceMetadata.hasIndex(index);
    }

    private void poll(NodeId localNodeId)
    {
        try
        {
            Directory directory = ClusterMetadata.current().directory;
            if (!initialized)
            {
                Map<NodeId, NodeIndexStatuses> all = SystemDistributedKeyspace.readAllIndexStatuses();
                all.forEach((nodeId, statuses) -> {
                    if (nodeId.equals(localNodeId))
                        return;
                    if (directory.peerState(nodeId) == NodeState.LEFT)
                        removeDepartedPeer(nodeId);
                    else
                        applyPeerStatuses(nodeId, statuses);
                });
                removePeersMissingFrom(all.keySet(), directory);
                initialized = true;
                logger.info("Loaded index statuses from system table for {} nodes", all.size());
                return;
            }

            Map<NodeId, UUID> versions = SystemDistributedKeyspace.readIndexStatusVersions();
            for (Map.Entry<NodeId, UUID> version : versions.entrySet())
            {
                NodeId nodeId = version.getKey();
                if (nodeId.equals(localNodeId))
                    continue;
                if (directory.peerState(nodeId) == NodeState.LEFT)
                {
                    removeDepartedPeer(nodeId);
                    continue;
                }
                // An older version than the one already applied may arrive from a replica that missed writes.
                if (!isNewer(version.getValue(), peerVersions.get(nodeId)))
                    continue;
                NodeIndexStatuses statuses = SystemDistributedKeyspace.readNodeIndexStatuses(nodeId);
                if (isNewer(statuses.version, peerVersions.get(nodeId)))
                    applyPeerStatuses(nodeId, statuses);
            }
            removePeersMissingFrom(versions.keySet(), directory);
        }
        catch (UncheckedInterruptedException e)
        {
            Thread.currentThread().interrupt();
        }
        catch (Exception e)
        {
            logger.warn("Unable to poll index statuses: {}", e.getMessage());
        }
    }

    private static boolean isNewer(@Nullable UUID version, @Nullable UUID applied)
    {
        if (applied == null)
            return true;
        return version != null && TimeUUID.fromUuid(version).compareTo(TimeUUID.fromUuid(applied)) > 0;
    }

    private void applyPeerStatuses(NodeId nodeId, NodeIndexStatuses statuses)
    {
        peerVersions.put(nodeId, statuses.version);
        peerIndexStatus.put(nodeId, statuses.statuses);
    }

    private void removeDepartedPeer(NodeId nodeId)
    {
        peerVersions.remove(nodeId);
        peerIndexStatus.remove(nodeId);
        try
        {
            SystemDistributedKeyspace.removeNodeIndexStatuses(nodeId);
        }
        catch (RequestExecutionException e)
        {
            logger.debug("Unable to remove index statuses of departed node {}, will retry: {}", nodeId, e.getMessage());
        }
    }

    private void removePeersMissingFrom(Set<NodeId> present, Directory directory)
    {
        for (NodeId nodeId : new ArrayList<>(peerVersions.keySet()))
        {
            // A read that fell back to ONE can miss a member's partition, so only peers that are no longer members are removed.
            NodeState state = directory.peerState(nodeId);
            if (!present.contains(nodeId) && (state == null || state == NodeState.LEFT))
            {
                peerVersions.remove(nodeId);
                peerIndexStatus.remove(nodeId);
            }
        }
    }
}
