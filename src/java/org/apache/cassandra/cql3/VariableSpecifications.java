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
package org.apache.cassandra.cql3;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;

import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.LegacyTimeUUIDType;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;

public class VariableSpecifications
{
    // The number of different value types a named marker can be bound to. No real statement comes close, and it bounds
    // the cost of the check: each occurrence of a marker is compared with at most this many types.
    private static final int MAX_TYPES_PER_MARKER = 16;

    private final List<ColumnIdentifier> variableNames;
    private final List<ColumnSpecification> specs;
    private volatile ImmutableList<ColumnSpecification> immutableSpecs;
    private final ColumnMetadata[] targetColumns;
    // TODO (desired): this is an ugly way to figure out which sub statement we're using as a key in transactions, but path of least resistance...
    private @Nullable Object[] targetOwners;
    // The distinct types bound so far to each of the named markers used more than once in the statement. Computed when
    // the first named marker is added, and empty if no name is reused.
    private @Nullable Map<ColumnIdentifier, List<BoundType>> reusedMarkerTypes;

    public VariableSpecifications(List<ColumnIdentifier> variableNames)
    {
        this.variableNames = variableNames;
        this.specs = Arrays.asList(new ColumnSpecification[variableNames.size()]);
        this.targetColumns = new ColumnMetadata[variableNames.size()];
    }

    public void setSaveTargetOwners(boolean saveTargetOwners)
    {
        this.targetOwners = saveTargetOwners ? new Object[variableNames.size()] : null;
    }


    /**
     * Returns an empty instance of <code>VariableSpecifications</code>.
     * @return an empty instance of <code>VariableSpecifications</code>
     */
    public static VariableSpecifications empty()
    {
        return new VariableSpecifications(Collections.emptyList());
    }

    public boolean isEmpty()
    {
        return variableNames.isEmpty();
    }

    public List<ColumnSpecification> getBindVariables()
    {
        return specs;
    }

    public ImmutableList<ColumnSpecification> getImmutableBindVariables()
    {
        ImmutableList<ColumnSpecification> result = immutableSpecs;
        if (result == null) // strong syncrhronization is not needed, it is ok if sometimes we create several immutable lists
        {
            result = ImmutableList.copyOf(specs);
            immutableSpecs = result;
        }
        return result;
    }

    /**
     * Returns an array with the same length as the number of partition key columns for the table corresponding
     * to table.  Each short in the array represents the bind index of the marker that holds the value for that
     * partition key column.  If there are no bind markers for any of the partition key columns, null is returned.
     *
     * Callers of this method should ensure that all statements operate on the same table.
     */
    public short[] getPartitionKeyBindVariableIndexes(TableMetadata metadata, Object targetOwner)
    {
        short[] partitionKeyPositions = new short[metadata.partitionKeyColumns().size()];
        boolean[] set = new boolean[partitionKeyPositions.length];
        for (int i = 0; i < targetColumns.length; i++)
        {
            ColumnMetadata targetColumn = targetColumns[i];
            if (targetColumn != null && targetColumn.isPartitionKey() && (targetOwners == null || (targetOwner != null && targetOwners[i] == targetOwner)))
            {
                assert targetColumn.ksName.equals(metadata.keyspace) && targetColumn.cfName.equals(metadata.name);
                partitionKeyPositions[targetColumn.position()] = (short) i;
                set[targetColumn.position()] = true;
            }
        }

        for (boolean b : set)
            if (!b)
                return null;

        return partitionKeyPositions;
    }

    public void add(int bindIndex, ColumnSpecification spec, Object owner)
    {
        assert immutableSpecs == null : "bind variable specs cannot be modified once we started to use them";
        if (spec instanceof ColumnMetadata)
            targetColumns[bindIndex] = (ColumnMetadata) spec;

        if (targetOwners != null)
            targetOwners[bindIndex] = owner;

        ColumnIdentifier bindMarkerName = variableNames.get(bindIndex);
        // Use the user name, if there is one
        if (bindMarkerName != null)
        {
            checkReusedBindMarkerType(bindMarkerName, spec.type);
            spec = new ColumnSpecification(spec.ksName, spec.cfName, bindMarkerName, spec.type);
        }
        specs.set(bindIndex, spec);
    }

    /**
     * Checks that a named bind marker used several times in a statement is always used with types that can hold a
     * common value, as all its occurrences are bound to the same value.
     * <p>
     * Markers are not always registered in the order in which they appear in the statement: an INSERT, for example,
     * registers the markers of its regular columns before those of its primary key columns. The new type is therefore
     * checked against the types of all the occurrences already registered, whatever their position. It is checked
     * against each of them because the compatibility is not transitive: a blob can hold the same value as an int or
     * as a text, but an int and a text cannot hold the same value. A marker bound to more than
     * {@link #MAX_TYPES_PER_MARKER} different value types is rejected, and the value type of each occurrence is computed
     * once: each occurrence is then compared with at most {@link #MAX_TYPES_PER_MARKER} types, at a cost bounded by the
     * size of its own type, which keeps the check linear in the size of the statement.
     */
    private void checkReusedBindMarkerType(ColumnIdentifier name, AbstractType<?> type)
    {
        if (reusedMarkerTypes == null)
            reusedMarkerTypes = findReusedMarkers();

        List<BoundType> bound = reusedMarkerTypes.get(name);
        if (bound == null)
            return;

        AbstractType<?> valueType = toValueType(type);
        for (BoundType other : bound)
        {
            // An equal value type has already been checked against every type bound to the marker
            if (other.valueType.equals(valueType))
                return;
            if (!canHoldSameValue(valueType, other.valueType))
                throw new InvalidRequestException(String.format("Bind variable '%s' is used for columns of incompatible types: %s and %s",
                                                                name, other.type.asCQL3Type(), type.asCQL3Type()));
        }

        if (bound.size() == MAX_TYPES_PER_MARKER)
            throw new InvalidRequestException(String.format("Bind variable '%s' is used with more than %d different types",
                                                            name, MAX_TYPES_PER_MARKER));
        bound.add(new BoundType(type, valueType));
    }

    /**
     * Returns the names of the markers used more than once in the statement, each with an empty list of types, in a
     * single pass over the markers. A statement that does not reuse any name gets the shared empty map.
     */
    private Map<ColumnIdentifier, List<BoundType>> findReusedMarkers()
    {
        Set<ColumnIdentifier> names = new HashSet<>();
        Map<ColumnIdentifier, List<BoundType>> reused = new HashMap<>();
        for (ColumnIdentifier name : variableNames)
        {
            if (name != null && !names.add(name))
                reused.computeIfAbsent(name, n -> new ArrayList<>(1));
        }
        return reused.isEmpty() ? Collections.emptyMap() : reused;
    }

    /**
     * Checks if a single value can be bound to markers of the 2 specified value types, as returned by
     * {@link #toValueType}.
     */
    private static boolean canHoldSameValue(AbstractType<?> a, AbstractType<?> b)
    {
        return a.isValueCompatibleWith(b) || b.isValueCompatibleWith(a);
    }

    /**
     * Strips from the type what has no impact on the values that can be bound to a marker: the clustering order,
     * whether a collection or a UDT is frozen, and whether the column is a counter (counter updates bind a bigint).
     * <p>
     * The marker of an IN restriction on a clustering column is a list of the type of the column, so the clustering
     * order is stripped from the elements of a list too. The legacy timeuuid type, which timeuuid_as_blob and
     * user-defined functions use for a timeuuid argument, accepts any UUID, as the uuid type does: it is mapped to uuid
     * at the top level only.
     */
    private static AbstractType<?> toValueType(AbstractType<?> type)
    {
        type = type.unwrap();
        if (type instanceof ListType)
        {
            AbstractType<?> elements = ((ListType<?>) type).getElementsType();
            if (elements.isReversed())
                type = ListType.getInstance(elements.unwrap(), false);
        }
        if (type instanceof LegacyTimeUUIDType)
            return UUIDType.instance;
        return type.isCounter() ? LongType.instance : type.freeze();
    }

    @Override
    public String toString()
    {
        return specs.toString();
    }

    /**
     * A type a reused marker is bound to: the type of the receiver, for error messages, and its value type, for
     * comparisons.
     */
    private static final class BoundType
    {
        private final AbstractType<?> type;
        private final AbstractType<?> valueType;

        private BoundType(AbstractType<?> type, AbstractType<?> valueType)
        {
            this.type = type;
            this.valueType = valueType;
        }
    }
}
