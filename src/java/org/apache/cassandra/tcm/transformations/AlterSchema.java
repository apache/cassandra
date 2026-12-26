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

package org.apache.cassandra.tcm.transformations;

import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.Sets;
import com.google.common.collect.Streams;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.AccordConfig.TransactionalRangeMigration;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.AlreadyExistsException;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.schema.DistributedSchema;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceMetadata.KeyspaceDiff;
import org.apache.cassandra.schema.Keyspaces;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.SchemaDelta;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.schema.ViewMetadata;
import org.apache.cassandra.schema.Views;
import org.apache.cassandra.service.consensus.migration.ConsensusMigrationState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadata.Transformer;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.ownership.DataPlacement;
import org.apache.cassandra.tcm.ownership.DataPlacements;
import org.apache.cassandra.tcm.sequences.LockedRanges;
import org.apache.cassandra.tcm.serialization.AsymmetricMetadataSerializer;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.vint.VIntCoding;

import static com.google.common.base.Preconditions.checkState;
import static com.google.common.collect.ImmutableSet.toImmutableSet;
import static org.apache.cassandra.cql3.statements.schema.AlterSchemaStatement.NO_EXECUTION_TIMESTAMP;
import static org.apache.cassandra.exceptions.ExceptionCode.ALREADY_EXISTS;
import static org.apache.cassandra.exceptions.ExceptionCode.CONFIG_ERROR;
import static org.apache.cassandra.exceptions.ExceptionCode.INVALID;
import static org.apache.cassandra.exceptions.ExceptionCode.SERVER_ERROR;
import static org.apache.cassandra.exceptions.ExceptionCode.SYNTAX_ERROR;

public class AlterSchema implements Transformation
{
    private static final Logger logger = LoggerFactory.getLogger(AlterSchema.class);
    public static final Serializer serializer = new Serializer();

    // null if this is resolved
    private final SchemaTransformation schemaTransformation;
    private final Resolved resolved;

    public AlterSchema(SchemaTransformation schemaTransformation)
    {
        this(schemaTransformation, null);
    }

    private AlterSchema(SchemaTransformation schemaTransformation, Resolved resolved)
    {
        this.schemaTransformation = schemaTransformation;
        this.resolved = resolved;
    }

    @Override
    public Kind kind()
    {
        return Kind.SCHEMA_CHANGE;
    }

    public boolean eligibleToCommit(ClusterMetadata metadata)
    {
        return resolved != null
               ? metadata.schema.lastModified().is(resolved.schemaEpoch) && metadata.directory.lastModified().is(resolved.directoryEpoch)
               : schemaTransformation.compatibleWith(metadata);
    }

    /**
     * Returns this change as the schema elements that it created, altered or dropped when it was executed. That gives
     * the same schema on every node, while executing a statement again depends on the configuration of the node.
     *
     * @param prev the metadata that this was executed on. The result can only be committed while its schema and directory,
     *             which has the datacenters, are current.
     */
    public AlterSchema resolve(ClusterMetadata prev, Success result)
    {
        checkState(resolved == null, "%s is resolved already", this);
        try
        {
            SchemaDelta delta = SchemaDelta.between(prev.schema.getKeyspaces(),
                                                    result.metadata.schema.getKeyspaces(),
                                                    prev.directory.commonSerializationVersion);
            return new AlterSchema(null, new Resolved(schemaTransformation.cql(),
                                                      prev.schema.lastModified(),
                                                      prev.directory.lastModified(),
                                                      delta,
                                                      DatabaseDescriptor.getTransactionalRangeMigration()));
        }
        catch (IOException e)
        {
            throw new InvalidRequestException("The schema change can't be serialized: " + e.getMessage());
        }
    }

    /**
     * @return true if a change that was resolved on one of these can be committed on the other
     */
    public static boolean dependsOnSameState(ClusterMetadata a, ClusterMetadata b)
    {
        return a.schema.lastModified().is(b.schema.lastModified()) && a.directory.lastModified().is(b.directory.lastModified());
    }

    @Override
    public final Result execute(ClusterMetadata prev)
    {
        if (resolved != null)
        {
            try
            {
                Keyspaces keyspaces = resolved.delta.applyTo(prev.schema.getKeyspaces());
                // share the ReplicationParams with the keys of the placements, for a fast lookup
                for (KeyspaceMetadata keyspace : keyspaces)
                {
                    ReplicationParams replication = prev.placements().deduplicateReplicationParams(keyspace.params.replication);
                    if (replication != keyspace.params.replication)
                        keyspaces = keyspaces.withAddedOrUpdated(keyspace.withSwapped(keyspace.params.withSwapped(replication)));
                }
                return execute(prev, keyspaces, resolved.rangeMigration);
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                logger.error("Failed to apply {}", this, t);
                return new Rejected(SERVER_ERROR, t.getMessage());
            }
        }

        Keyspaces newKeyspaces;
        try
        {
            // Applying the schema transformation may produce client warnings. If this is being executed by a follower
            // of the cluster metadata log, there is no client or ClientState, so warning collection is a no-op.
            // When a DDL statement is received from an actual client, the transformation is checked for validation
            // and warnings are captured at that point, before being submitted to the CMS.
            // If the coordinator is a CMS member, then this method will be called as part of committing to the metadata
            // log. In this case, there is a connected client and associated ClientState, so to avoid duplicate warnings
            // pause capture and resume after in applying the schema change.
            schemaTransformation.enterExecution();
            // Guard against an invalid SchemaTransformation supplying a TableMetadata with a future epoch
            newKeyspaces = schemaTransformation.apply(prev);
            newKeyspaces.forEach(ksm -> {
               ksm.tables.forEach(tm -> {
                   if (tm.epoch.isAfter(prev.nextEpoch()))
                       throw new InvalidRequestException(String.format("Invalid schema transformation. " +
                                                                       "Resultant epoch for table metadata of %s.%s (%d) " +
                                                                       "is greater than for cluster metadata (%d)",
                                                                       ksm.name, tm.name, tm.epoch.getEpoch(),
                                                                       prev.nextEpoch().getEpoch()));
               });
            });
        }
        catch (AlreadyExistsException t)
        {
            return new Rejected(ALREADY_EXISTS, t.getMessage());
        }
        catch (ConfigurationException t)
        {
            return new Rejected(CONFIG_ERROR, t.getMessage());
        }
        catch (InvalidRequestException t)
        {
            return new Rejected(INVALID, t.getMessage());
        }
        catch (SyntaxException t)
        {
            return new Rejected(SYNTAX_ERROR, t.getMessage());
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            return new Rejected(SERVER_ERROR, t.getMessage());
        }
        finally
        {
            schemaTransformation.exitExecution();
        }

        return execute(prev, newKeyspaces, DatabaseDescriptor.getTransactionalRangeMigration());
    }

    private static Result execute(ClusterMetadata prev, Keyspaces newKeyspaces, TransactionalRangeMigration rangeMigration)
    {
        Keyspaces.KeyspacesDiff diff = Keyspaces.diff(prev.schema.getKeyspaces(), newKeyspaces);

        // Used to ensure that any new or modified TableMetadata has the correct epoch
        Epoch nextEpoch = prev.nextEpoch();

        // Used to determine whether this schema change impacts data placements in any way.
        // If so, then reject the change if there are data movement operations inflight, i.e. if any ranges are locked.
        // If not, or if no ranges are locked then the change is permitted and placements recalculated as part of this
        // transformation.
        // Impact on data placements is determined as:
        // * Any new keyspace configured with a previously unused set of replication params
        // * Any existing keyspace with an altered set of replication params
        // * Dropping all keyspaces with a specific set of replication params
        Set<KeyspaceMetadata> affectsPlacements = new HashSet<>();
        Map<ReplicationParams, Set<KeyspaceMetadata>> keyspacesByReplication = groupByReplication(prev.schema.getKeyspaces());

        // Scan dropped keyspaces to check if any existing replication scheme will become unused after this change
        Map<ReplicationParams, Set<KeyspaceMetadata>> intendedToDrop = groupByReplication(diff.dropped);
        intendedToDrop.forEach((replication, keyspaces) -> {
            if (keyspaces.containsAll(keyspacesByReplication.get(replication)))
                affectsPlacements.addAll(keyspaces);
        });

        // Scan new keyspaces to check for any new replication schemes and to ensure that the metadata of new tables
        // in those keyspaces has the correct epoch
        for (KeyspaceMetadata newKSM : diff.created)
        {
            if (!keyspacesByReplication.containsKey(newKSM.params.replication))
                affectsPlacements.add(newKSM);

            Tables tables = Tables.of(normaliseTableEpochs(nextEpoch, newKSM.tables.stream()));
            Views views = Views.of(normaliseViewEpochs(nextEpoch, newKSM.views.stream()));
            newKeyspaces = newKeyspaces.withAddedOrUpdated(newKSM.withSwapped(tables).withSwapped(views));
        }

        // Scan modified keyspaces to check for replication changes and to ensure that any modified table metadata
        // has the correct epoch
        for (KeyspaceMetadata.KeyspaceDiff alteredKSM : diff.altered)
        {
            if (!alteredKSM.before.params.replication.equals(alteredKSM.after.params.replication))
                affectsPlacements.add(alteredKSM.before);

            Tables tables = Tables.of(alteredKSM.after.tables);
            for (TableMetadata created : normaliseTableEpochs(nextEpoch, alteredKSM.tables.created.stream()))
                tables = tables.withSwapped(created);

            for (TableMetadata altered : normaliseTableEpochs(nextEpoch, alteredKSM.tables.altered.stream().map(altered -> altered.after)))
                tables = tables.withSwapped(altered);

            Views views = Views.of(alteredKSM.after.views);
            for (ViewMetadata created : normaliseViewEpochs(nextEpoch, alteredKSM.views.created.stream()))
                views = views.withSwapped(created);

            for (ViewMetadata altered : normaliseViewEpochs(nextEpoch, alteredKSM.views.altered.stream().map(altered -> altered.after)))
                views = views.withSwapped(altered);

            newKeyspaces = newKeyspaces.withAddedOrUpdated(alteredKSM.after.withSwapped(tables).withSwapped(views));
        }

        // Changes which affect placement (i.e. new, removed or altered replication settings) are not allowed if there
        // are ongoing range movements, including node replacements and partial joins (nodes in write survey mode).
        if (!affectsPlacements.isEmpty())
        {
            logger.debug("Schema change affects data placements, relevant keyspaces: {}", affectsPlacements);
            if (!prev.lockedRanges.locked.isEmpty())
                return new Rejected(INVALID,
                                    String.format("The requested schema changes cannot be executed as they conflict " +
                                                  "with ongoing range movements. The changes for keyspaces %s are blocked " +
                                                  "by the locked ranges %s",
                                                  affectsPlacements.stream().map(k -> k.name).collect(Collectors.joining(",", "[", "]")),
                                                  prev.lockedRanges.locked));

        }

        DistributedSchema snapshotAfter = new DistributedSchema(newKeyspaces);
        ClusterMetadata.Transformer next = prev.transformer().with(snapshotAfter);
        if (!affectsPlacements.isEmpty())
        {
            // state.schema is a DistributedSchema, so doesn't include local keyspaces. If we don't explicitly include those
            // here, their placements won't be calculated, effectively dropping them from the new versioned state
            Keyspaces allKeyspaces = prev.schema.getKeyspaces().withAddedOrReplaced(snapshotAfter.getKeyspaces());
            DataPlacements calculatedPlacements = ClusterMetadataService.instance()
                                                                       .placementProvider()
                                                                       .calculatePlacements(prev.nextEpoch(), prev.tokenMap.toRanges(), prev, allKeyspaces);

            DataPlacements.Builder newPlacementsBuilder = DataPlacements.builder(calculatedPlacements.size());
            calculatedPlacements.forEach((params, newPlacement) -> {
                DataPlacement previousPlacement = prev.placement(params);
                // Preserve placement versioning that has resulted from natural application where possible
                if (previousPlacement.equivalentTo(newPlacement))
                    newPlacementsBuilder.with(params, previousPlacement);
                else
                    newPlacementsBuilder.with(params, newPlacement);
            });
            next = next.with(newPlacementsBuilder.build());
        }
        next = maybeUpdateConsensusMigrationState(prev.consensusMigrationState, next, diff.altered, diff.dropped, rangeMigration);
        return Transformation.success(next, LockedRanges.AffectedRanges.EMPTY);
    }

    private static Map<ReplicationParams, Set<KeyspaceMetadata>> groupByReplication(Keyspaces keyspaces)
    {
        Map<ReplicationParams, Set<KeyspaceMetadata>> byReplication = new HashMap<>();
        for (KeyspaceMetadata ksm : keyspaces)
        {
            ReplicationParams params = ksm.params.replication;
            Set<KeyspaceMetadata> forReplication = byReplication.computeIfAbsent(params, p -> new HashSet<>());
            forReplication.add(ksm);
        }
        return byReplication;
    }

    public static Transformer maybeUpdateConsensusMigrationState(ConsensusMigrationState prev, Transformer next, ImmutableList<KeyspaceDiff> altered, Keyspaces dropped)
    {
        return maybeUpdateConsensusMigrationState(prev, next, altered, dropped, DatabaseDescriptor.getTransactionalRangeMigration());
    }

    private static Transformer maybeUpdateConsensusMigrationState(ConsensusMigrationState prev, Transformer next, ImmutableList<KeyspaceDiff> altered, Keyspaces dropped, TransactionalRangeMigration migration)
    {
        ConsensusMigrationState migrationState = prev;

        Set<TableId> droppedIds = Streams.concat(altered.stream().flatMap(diff -> diff.tables.dropped.stream().map(TableMetadata::id)),
                                                 dropped.stream().flatMap(ks -> ks.tables.stream().map(TableMetadata::id)))
                                         .collect(toImmutableSet());

        if (!droppedIds.isEmpty())
            migrationState = migrationState.withMigrationsRemovedFor(droppedIds);

        Set<TableId> completedIds = altered.stream()
                .flatMap(diff -> diff.tables.altered.stream())
                .filter(alt -> alt.before.params.transactionalMigrationFrom.isMigrating()
                        && !alt.after.params.transactionalMigrationFrom.isMigrating())
                .map(alt -> alt.after.id)
                .collect(toImmutableSet());

        if (!completedIds.isEmpty())
            migrationState = migrationState.withMigrationsCompletedFor(completedIds);

        Map<TableId, TableMetadata> reversals = altered.stream()
                .flatMap(diff -> diff.tables.altered.stream())
                .filter(alt -> alt.before.params.transactionalMigrationFrom.from == alt.after.params.transactionalMode)
                .map(alt -> alt.after)
                .collect(Collectors.toMap(TableMetadata::id, Function.identity()));


        // we treat explicitly switched migration types as a new migration here
        Set<TableMetadata> started = altered.stream()
                .flatMap(diff -> diff.tables.altered.stream())
                .filter(alt -> !reversals.containsKey(alt.after.id))
                .filter(alt -> alt.after.params.transactionalMigrationFrom.isMigrating()
                        && !alt.before.params.transactionalMigrationFrom.isMigrating())
                .map(alt -> alt.after)
                .collect(Collectors.toUnmodifiableSet());

        Set<TableId> startedAndReversed = Sets.intersection(started.stream().map(TableMetadata::id).collect(Collectors.toSet()), reversals.keySet());
        checkState(startedAndReversed.isEmpty(), "Set of tables starting migration and reversing migration should not intersect");

        if (!started.isEmpty())
        {
            List<Range<Token>> ranges;
            switch (migration)
            {
                default: throw new IllegalStateException("Unhandled transactional range migration: " + migration);
                case auto:
                    Token minToken = DatabaseDescriptor.getPartitioner().getMinimumToken();
                    ranges = Range.normalize(Collections.singletonList(new Range<>(minToken, minToken)));
                    break;
                case explicit:
                    ranges = Collections.emptyList();
                    break;
            }

            // Always create the migration state even if nothing is currently migrating, the empty state
            // signals that a migration is in progress with no migrating ranges and corresponds to transactionalMigrationFrom != none
            migrationState = migrationState.withRangesMigrating(started, ranges, true);
        }

        migrationState = migrationState.withReversedMigrations(reversals, next.epoch());

        if (migrationState != prev)
            next = next.with(migrationState);

        return next;
    }

    private static Iterable<TableMetadata> normaliseTableEpochs(Epoch nextEpoch, Stream<TableMetadata> tables)
    {
        return tables.map(tm -> tm.epoch.is(nextEpoch)
                                ? tm
                                : tm.unbuild().epoch(nextEpoch).build())
                     .collect(Collectors.toList());
    }

    private static Iterable<ViewMetadata> normaliseViewEpochs(Epoch nextEpoch, Stream<ViewMetadata> views)
    {
        return views.map(vm -> vm.metadata.epoch.is(nextEpoch)
                                ? vm
                                : vm.copy(vm.metadata.unbuild().epoch(nextEpoch).build()))
                     .collect(Collectors.toList());
    }

    /**
     * What a schema transformation did when it was executed.
     */
    private static class Resolved
    {
        // only to show in the log and the virtual tables
        private final String cql;
        private final Epoch schemaEpoch;
        private final Epoch directoryEpoch;
        private final SchemaDelta delta;
        private final TransactionalRangeMigration rangeMigration;

        private Resolved(String cql, Epoch schemaEpoch, Epoch directoryEpoch, SchemaDelta delta, TransactionalRangeMigration rangeMigration)
        {
            this.cql = cql;
            this.schemaEpoch = schemaEpoch;
            this.directoryEpoch = directoryEpoch;
            this.delta = delta;
            this.rangeMigration = rangeMigration;
        }
    }

    static class Serializer implements AsymmetricMetadataSerializer<Transformation, AlterSchema>
    {
        @Override
        public void serialize(Transformation t, DataOutputPlus out, Version version) throws IOException
        {
            Resolved resolved = ((AlterSchema) t).resolved;
            if (version.isAtLeast(Version.V11))
            {
                out.writeBoolean(resolved != null);
                if (resolved != null)
                {
                    ByteBufferUtil.writeWithVIntLength(ByteBufferUtil.bytes(resolved.cql), out);
                    Epoch.serializer.serialize(resolved.schemaEpoch, out, version);
                    Epoch.serializer.serialize(resolved.directoryEpoch, out, version);
                    SchemaDelta.serializer.serialize(resolved.delta, out, version);
                    out.writeUTF(resolved.rangeMigration.name());
                    return;
                }
            }
            else if (resolved != null)
            {
                throw new IllegalStateException("Serialization version is before V11, can't serialize a resolved schema change: " + t);
            }

            SchemaTransformation.serializer.serialize(((AlterSchema) t).schemaTransformation, out, version);
            if (version.isAtLeast(Version.V5))
            {
                long fixedTimestamp = ((AlterSchema)t).schemaTransformation.fixedTimestampMicros().orElse(NO_EXECUTION_TIMESTAMP);
                out.writeVInt(fixedTimestamp);
            }
        }

        @Override
        public AlterSchema deserialize(DataInputPlus in, Version version) throws IOException
        {
            if (version.isAtLeast(Version.V11) && in.readBoolean())
            {
                String cql = ByteBufferUtil.string(ByteBufferUtil.readWithVIntLength(in));
                Epoch schemaEpoch = Epoch.serializer.deserialize(in, version);
                Epoch directoryEpoch = Epoch.serializer.deserialize(in, version);
                SchemaDelta delta = SchemaDelta.serializer.deserialize(in, version);
                return new AlterSchema(null, new Resolved(cql, schemaEpoch, directoryEpoch, delta, TransactionalRangeMigration.valueOf(in.readUTF())));
            }

            SchemaTransformation transformation = SchemaTransformation.serializer.deserialize(in, version);
            if (version.isAtLeast(Version.V5))
            {
                long timestamp = in.readVInt();
                if (transformation instanceof AlterSchemaStatement)
                    ((AlterSchemaStatement) transformation).setExecutionTimestamp(timestamp);
            }
            return new AlterSchema(transformation);
        }

        @Override
        public long serializedSize(Transformation t, Version version)
        {
            long size = version.isAtLeast(Version.V11) ? TypeSizes.BOOL_SIZE : 0;
            Resolved resolved = ((AlterSchema) t).resolved;
            if (resolved != null)
                return size
                       + ByteBufferUtil.serializedSizeWithVIntLength(ByteBufferUtil.bytes(resolved.cql))
                       + Epoch.serializer.serializedSize(resolved.schemaEpoch, version)
                       + Epoch.serializer.serializedSize(resolved.directoryEpoch, version)
                       + SchemaDelta.serializer.serializedSize(resolved.delta, version)
                       + TypeSizes.sizeof(resolved.rangeMigration.name());

            size += SchemaTransformation.serializer.serializedSize(((AlterSchema) t).schemaTransformation, version);
            if (version.isAtLeast(Version.V5))
                size += VIntCoding.computeVIntSize(((AlterSchema)t).schemaTransformation.fixedTimestampMicros().orElse(NO_EXECUTION_TIMESTAMP));
            return size;
        }
    }

    @Override
    public String toString()
    {
        return "AlterSchema{" +
               (resolved != null ? "cql='" + resolved.cql + '\'' : "schemaTransformation=" + schemaTransformation) +
               '}';
    }
}
