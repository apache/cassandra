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

import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Sets;

import org.apache.cassandra.auth.AuthKeyspace;
import org.apache.cassandra.db.Digest;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.service.accord.AccordKeyspace;
import org.apache.cassandra.tracing.TraceKeyspace;

import static org.apache.cassandra.db.Directories.TABLE_DIRECTORY_NAME_SEPARATOR;
import static org.apache.cassandra.utils.LocalizeString.toLowerCaseLocalized;

/**
 * When adding new String keyspace names here, double check if it needs to be added to PartitionDenylist.canDenylistKeyspace
 */
public final class SchemaConstants
{
    public static final Pattern PATTERN_WORD_CHARS = Pattern.compile("\\w+");
    public static final Pattern PATTERN_NON_WORD_CHAR = Pattern.compile("\\W");

    public static final String SYSTEM_KEYSPACE_NAME = "system";
    public static final String SCHEMA_KEYSPACE_NAME = "system_schema";
    public static final String METADATA_KEYSPACE_NAME = "system_cluster_metadata";

    public static final String TRACE_KEYSPACE_NAME = "system_traces";
    public static final String ACCORD_KEYSPACE_NAME = "system_accord";
    public static final String AUTH_KEYSPACE_NAME = "system_auth";
    public static final String DISTRIBUTED_KEYSPACE_NAME = "system_distributed";

    public static final String VIRTUAL_SCHEMA = "system_virtual_schema";
    public static final String VIRTUAL_VIEWS = "system_views";
    public static final String VIRTUAL_METRICS = "system_metrics";
    public static final String VIRTUAL_ACCORD_DEBUG = "system_accord_debug";
    public static final String VIRTUAL_ACCORD_DEBUG_REMOTE = "system_accord_debug_remote";

    public static final String DUMMY_KEYSPACE_OR_TABLE_NAME = "--dummy--";

    /* system keyspace names (the ones with LocalStrategy replication strategy) */
    public static final Set<String> LOCAL_SYSTEM_KEYSPACE_NAMES =
        ImmutableSet.of(SYSTEM_KEYSPACE_NAME, SCHEMA_KEYSPACE_NAME, ACCORD_KEYSPACE_NAME);

    /* virtual table system keyspace names */
    public static final Set<String> VIRTUAL_SYSTEM_KEYSPACE_NAMES =
        ImmutableSet.of(VIRTUAL_SCHEMA, VIRTUAL_VIEWS, VIRTUAL_METRICS, VIRTUAL_ACCORD_DEBUG, VIRTUAL_ACCORD_DEBUG_REMOTE);

    /* replicate system keyspace names (the ones with a "true" replication strategy) */
    public static final Set<String> REPLICATED_SYSTEM_KEYSPACE_NAMES =
        ImmutableSet.of(TRACE_KEYSPACE_NAME, AUTH_KEYSPACE_NAME, DISTRIBUTED_KEYSPACE_NAME, METADATA_KEYSPACE_NAME);

    /*
     * System table name sets aliased by the keyspace classes. These MUST only reference compile-time String
     * constants (inlined by javac), so Converters.TABLE_COUNT_THRESHOLD_TO_GUARDRAIL can run during YAML parsing
     * without initializing keyspace classes before DatabaseDescriptor is configured (CASSANDRA-21156).
     * SchemaKeyspaceTables.ALL is the only non-constant; that class only holds table name constants.
     */
    public static final Set<String> SYSTEM_KEYSPACE_TABLE_NAMES =
        ImmutableSet.of(SystemKeyspace.BATCHES,
                        SystemKeyspace.PAXOS,
                        SystemKeyspace.PAXOS_REPAIR_HISTORY,
                        SystemKeyspace.BUILT_INDEXES,
                        SystemKeyspace.LOCAL,
                        SystemKeyspace.PEERS_V2,
                        SystemKeyspace.PEER_EVENTS_V2,
                        SystemKeyspace.COMPACTION_HISTORY,
                        SystemKeyspace.SSTABLE_ACTIVITY_V2,
                        SystemKeyspace.TABLE_ESTIMATES,
                        SystemKeyspace.AVAILABLE_RANGES_V2,
                        SystemKeyspace.TRANSFERRED_RANGES_V2,
                        SystemKeyspace.VIEW_BUILDS_IN_PROGRESS,
                        SystemKeyspace.BUILT_VIEWS,
                        SystemKeyspace.PREPARED_STATEMENTS,
                        SystemKeyspace.REPAIRS,
                        SystemKeyspace.TOP_PARTITIONS,
                        SystemKeyspace.LEGACY_PEERS,
                        SystemKeyspace.LEGACY_PEER_EVENTS,
                        SystemKeyspace.LEGACY_TRANSFERRED_RANGES,
                        SystemKeyspace.LEGACY_AVAILABLE_RANGES,
                        SystemKeyspace.LEGACY_SIZE_ESTIMATES,
                        SystemKeyspace.LEGACY_SSTABLE_ACTIVITY,
                        SystemKeyspace.METADATA_LOG,
                        SystemKeyspace.SNAPSHOT_TABLE_NAME,
                        SystemKeyspace.CONSENSUS_MIGRATION_STATE);

    public static final Set<String> TRACE_KEYSPACE_TABLE_NAMES =
        ImmutableSet.of(TraceKeyspace.SESSIONS, TraceKeyspace.EVENTS);

    public static final Set<String> AUTH_KEYSPACE_TABLE_NAMES =
        ImmutableSet.of(AuthKeyspace.ROLES,
                        AuthKeyspace.ROLE_MEMBERS,
                        AuthKeyspace.ROLE_PERMISSIONS,
                        AuthKeyspace.RESOURCE_ROLE_INDEX,
                        AuthKeyspace.NETWORK_PERMISSIONS,
                        AuthKeyspace.CIDR_PERMISSIONS,
                        AuthKeyspace.CIDR_GROUPS,
                        AuthKeyspace.IDENTITY_TO_ROLES);

    public static final Set<String> DISTRIBUTED_KEYSPACE_TABLE_NAMES =
        ImmutableSet.of(SystemDistributedKeyspace.REPAIR_HISTORY,
                        SystemDistributedKeyspace.PARENT_REPAIR_HISTORY,
                        SystemDistributedKeyspace.VIEW_BUILD_STATUS,
                        SystemDistributedKeyspace.PARTITION_DENYLIST_TABLE,
                        SystemDistributedKeyspace.AUTO_REPAIR_HISTORY,
                        SystemDistributedKeyspace.AUTO_REPAIR_PRIORITY,
                        SystemDistributedKeyspace.COMPRESSION_DICTIONARIES);

    public static final Set<String> ACCORD_KEYSPACE_TABLE_NAMES =
        ImmutableSet.of(AccordKeyspace.COMMANDS_FOR_KEY, AccordKeyspace.JOURNAL);

    public static final Set<String> METADATA_KEYSPACE_TABLE_NAMES =
        ImmutableSet.of(DistributedMetadataLogKeyspace.TABLE_NAME);

    /**
     * The longest permissible KS or CF name.
     *
     * Before CASSANDRA-16956, we used to care about not having the entire path longer than 255 characters because of
     * Windows support but this limit is by implementing CASSANDRA-16956 not in effect anymore.
     */
    public static final int NAME_LENGTH = 48;

    /**
     * Longest acceptable file name. Longer names lead to too long file name error.
     */
    public static final int FILENAME_LENGTH = 255;

    /**
     * Length of a table uuid as a hex string.
     */
    public static final int TABLE_UUID_AS_HEX_LENGTH = 32;

    /**
     * Longest acceptable table name, so it can be used in a directory
     * name constructed with a suffix of a table id and a separator.
     */
    public static final int TABLE_NAME_LENGTH = FILENAME_LENGTH - TABLE_UUID_AS_HEX_LENGTH - TABLE_DIRECTORY_NAME_SEPARATOR.length();

    // 59adb24e-f3cd-3e02-97f0-5b395827453f
    public static final UUID emptyVersion;

    public static final List<String> LEGACY_AUTH_TABLES = Arrays.asList("credentials", "users", "permissions");

    /**
     * Validates that a name is not empty and contains only alphanumeric characters or
     * underscore, so it can be used in file or directory names.
     *
     * @param name the name to check
     * @return whether the non-empty name contains only valid characters
     */
    public static boolean isValidCharsName(String name)
    {
        return name != null && !name.isEmpty() && PATTERN_WORD_CHARS.matcher(name).matches();
    }

    static
    {
        emptyVersion = UUID.nameUUIDFromBytes(Digest.forSchema().digest());
    }

    /**
     * @return whether the table is an Accord Journal tabe
     */
    public static boolean isAccordJournal(String keyspaceName, String tableName)
    {
        return keyspaceName.equals(SchemaConstants.ACCORD_KEYSPACE_NAME) && tableName.equals(AccordKeyspace.JOURNAL);
    }

    /**
     * @return whether or not the keyspace is a really system one (w/ LocalStrategy, unmodifiable, hardcoded)
     */
    public static boolean isLocalSystemKeyspace(String keyspaceName)
    {
        return LOCAL_SYSTEM_KEYSPACE_NAMES.contains(toLowerCaseLocalized(keyspaceName)) || isVirtualSystemKeyspace(keyspaceName);
    }

    /**
     * @return whether or not the keyspace is a replicated system ks (system_auth, system_traces, system_distributed)
     */
    public static boolean isReplicatedSystemKeyspace(String keyspaceName)
    {
        return REPLICATED_SYSTEM_KEYSPACE_NAMES.contains(toLowerCaseLocalized(keyspaceName));
    }

    /**
     * Checks if the keyspace is a virtual system keyspace.
     * @return {@code true} if the keyspace is a virtual system keyspace, {@code false} otherwise.
     */
    public static boolean isVirtualSystemKeyspace(String keyspaceName)
    {
        return VIRTUAL_SYSTEM_KEYSPACE_NAMES.contains(toLowerCaseLocalized(keyspaceName));
    }

    /**
     * Checks if the keyspace is a system keyspace (local replicated or virtual).
     * @return {@code true} if the keyspace is a system keyspace, {@code false} otherwise.
     */
    public static boolean isSystemKeyspace(String keyspaceName)
    {
        return isLocalSystemKeyspace(keyspaceName) // this includes vtables
                || isReplicatedSystemKeyspace(keyspaceName);
    }

    /**
     * @return whether or not the keyspace is a non-virtual, system keyspace
     */
    public static boolean isNonVirtualSystemKeyspace(String keyspaceName)
    {
        final String lowercaseKeyspaceName = toLowerCaseLocalized(keyspaceName);
        return LOCAL_SYSTEM_KEYSPACE_NAMES.contains(lowercaseKeyspaceName)
               || REPLICATED_SYSTEM_KEYSPACE_NAMES.contains(lowercaseKeyspaceName);
    }

    /**
     * Returns the set of all system keyspaces
     * @return all system keyspaces
     */
    public static Set<String> getSystemKeyspaces()
    {
        return Sets.union(Sets.union(LOCAL_SYSTEM_KEYSPACE_NAMES, REPLICATED_SYSTEM_KEYSPACE_NAMES), VIRTUAL_SYSTEM_KEYSPACE_NAMES);
    }

    /**
     * Returns the set of local and replicated system keyspace names
     * @return all local and replicated system keyspace names
     */
    public static Set<String> getLocalAndReplicatedSystemKeyspaceNames()
    {
        return Sets.union(LOCAL_SYSTEM_KEYSPACE_NAMES, REPLICATED_SYSTEM_KEYSPACE_NAMES);
    }
    
    /**
     * Returns the set of all local and replicated system table names.
     * Safe to call before {@link org.apache.cassandra.config.DatabaseDescriptor} is configured.
     * @return all local and replicated system table names
     */
    public static Set<String> getLocalAndReplicatedSystemTableNames()
    {
        return ImmutableSet.<String>builder()
                           .addAll(SYSTEM_KEYSPACE_TABLE_NAMES)
                           .addAll(SchemaKeyspaceTables.ALL)
                           .addAll(TRACE_KEYSPACE_TABLE_NAMES)
                           .addAll(AUTH_KEYSPACE_TABLE_NAMES)
                           .addAll(DISTRIBUTED_KEYSPACE_TABLE_NAMES)
                           .addAll(ACCORD_KEYSPACE_TABLE_NAMES)
                           .addAll(METADATA_KEYSPACE_TABLE_NAMES)
                           .build();
    }
}
