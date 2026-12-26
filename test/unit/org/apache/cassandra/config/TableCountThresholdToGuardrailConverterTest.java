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

package org.apache.cassandra.config;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.net.URL;

import org.junit.Test;

import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.schema.SchemaConstants;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTOREPAIR_ENABLE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Tests for {@link Converters#TABLE_COUNT_THRESHOLD_TO_GUARDRAIL} and
 * {@link Converters#KEYSPACE_COUNT_THRESHOLD_TO_GUARDRAIL}.
 * <p>
 * Both converters run while cassandra.yaml is parsed, before {@link DatabaseDescriptor} has a config. The table
 * converter used to initialize {@code SystemKeyspace}, whose {@code system.paxos} table declares
 * {@code PaxosUncommittedIndex}, whose static initializer reads the partitioner. A legacy
 * {@code table_count_warn_threshold} therefore failed startup with an NPE (CASSANDRA-21156).
 */
public class TableCountThresholdToGuardrailConverterTest
{
    private static final int LEGACY_THRESHOLD = 1000;

    // Their static initializers build table metadata from DatabaseDescriptor, so YAML parsing must not load them
    private static final String[] SYSTEM_KEYSPACE_CLASSES = {
        "org.apache.cassandra.db.SystemKeyspace",
        "org.apache.cassandra.service.paxos.uncommitted.PaxosUncommittedIndex",
        "org.apache.cassandra.schema.SchemaKeyspace",
        "org.apache.cassandra.tracing.TraceKeyspace",
        "org.apache.cassandra.auth.AuthKeyspace",
        "org.apache.cassandra.schema.SystemDistributedKeyspace"
    };

    @Test
    public void testConversionBeforeConfigDoesNotLoadSystemKeyspaceClasses() throws Throwable
    {
        // A private copy of the Cassandra classes: DatabaseDescriptor has no config and no keyspace class is loaded
        IsolatedClassLoader loader = new IsolatedClassLoader();
        Object tables = convertIsolated(loader, Converters.TABLE_COUNT_THRESHOLD_TO_GUARDRAIL);
        Object keyspaces = convertIsolated(loader, Converters.KEYSPACE_COUNT_THRESHOLD_TO_GUARDRAIL);

        for (String className : SYSTEM_KEYSPACE_CLASSES)
            assertFalse(className + " must not be loaded by the legacy threshold conversion", loader.isLoaded(className));

        assertEquals(LEGACY_THRESHOLD - SchemaConstants.getLocalAndReplicatedSystemTableNames().size(), tables);
        assertEquals(LEGACY_THRESHOLD - SchemaConstants.getLocalAndReplicatedSystemKeyspaceNames().size(), keyspaces);
    }

    @Test
    public void testTableCountThresholdConversion()
    {
        int systemTableCount = SchemaConstants.getLocalAndReplicatedSystemTableNames().size();
        assertTrue("Expected non-zero system tables", systemTableCount > 0);
        assertThresholdBoundaries(Converters.TABLE_COUNT_THRESHOLD_TO_GUARDRAIL, systemTableCount);
    }

    @Test
    public void testKeyspaceCountThresholdConversion()
    {
        int systemKeyspaceCount = SchemaConstants.getLocalAndReplicatedSystemKeyspaceNames().size();
        assertTrue("Expected non-zero system keyspaces", systemKeyspaceCount > 0);
        assertThresholdBoundaries(Converters.KEYSPACE_COUNT_THRESHOLD_TO_GUARDRAIL, systemKeyspaceCount);
    }

    @Test
    public void testAutoRepairTablesCountedOnlyWhenEnabled()
    {
        int withoutAutoRepair;
        int withAutoRepair;
        try (WithProperties properties = new WithProperties().set(AUTOREPAIR_ENABLE, false))
        {
            withoutAutoRepair = SchemaConstants.getLocalAndReplicatedSystemTableNames().size();
        }
        try (WithProperties properties = new WithProperties().set(AUTOREPAIR_ENABLE, true))
        {
            withAutoRepair = SchemaConstants.getLocalAndReplicatedSystemTableNames().size();
        }
        // system_distributed.auto_repair_history and system_distributed.auto_repair_priority
        assertEquals(withoutAutoRepair + 2, withAutoRepair);
    }

    private static void assertThresholdBoundaries(Converters converter, int systemCount)
    {
        assertEquals(1, converter.convert(systemCount + 1));
        assertEquals(systemCount + 1, converter.unconvert(1));

        int legacyThreshold = systemCount + 100;
        Object guardrailThreshold = converter.convert(legacyThreshold);
        assertEquals(100, guardrailThreshold);
        assertEquals(legacyThreshold, converter.unconvert(guardrailThreshold));
        assertNull(converter.unconvert(null));
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static Object convertIsolated(ClassLoader loader, Converters converter) throws Throwable
    {
        Class<? extends Enum> converters = (Class<? extends Enum>) Class.forName(Converters.class.getName(), true, loader);
        Method convert = converters.getMethod("convert", Object.class);
        try
        {
            return convert.invoke(Enum.valueOf(converters, converter.name()), LEGACY_THRESHOLD);
        }
        catch (InvocationTargetException e)
        {
            throw e.getCause();
        }
    }

    /**
     * Defines its own copy of every {@code org.apache.cassandra} class and delegates all other classes and resources
     * to the test class loader, so a test can see which Cassandra classes a call loads.
     */
    private static final class IsolatedClassLoader extends ClassLoader
    {
        private final ClassLoader delegate = TableCountThresholdToGuardrailConverterTest.class.getClassLoader();

        private IsolatedClassLoader()
        {
            super(null);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException
        {
            if (!name.startsWith("org.apache.cassandra."))
                return delegate.loadClass(name);

            synchronized (getClassLoadingLock(name))
            {
                Class<?> loaded = findLoadedClass(name);
                if (loaded != null)
                    return loaded;

                try (InputStream in = delegate.getResourceAsStream(name.replace('.', '/') + ".class"))
                {
                    if (in == null)
                        throw new ClassNotFoundException(name);
                    byte[] bytes = in.readAllBytes();
                    return defineClass(name, bytes, 0, bytes.length);
                }
                catch (IOException e)
                {
                    throw new ClassNotFoundException(name, e);
                }
            }
        }

        @Override
        public URL getResource(String name)
        {
            return delegate.getResource(name);
        }

        @Override
        public InputStream getResourceAsStream(String name)
        {
            return delegate.getResourceAsStream(name);
        }

        private boolean isLoaded(String className)
        {
            return findLoadedClass(className) != null;
        }
    }
}
