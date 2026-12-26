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
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;

import org.yaml.snakeyaml.Yaml;

import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.uncommitted.PaxosUncommittedIndex;

import static java.nio.charset.StandardCharsets.UTF_8;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Shared fixture for the tests that initialize {@link DatabaseDescriptor} from a cassandra.yaml that still uses
 * the legacy {@code table_count_warn_threshold} and {@code keyspace_count_warn_threshold} (CASSANDRA-21156).
 * Each such test needs a fresh JVM, so each lives in its own class (Ant forks a JVM per test class).
 */
final class LegacyThresholdYamlTestSupport
{
    private static final int LEGACY_TABLE_THRESHOLD = 400;
    private static final int LEGACY_KEYSPACE_THRESHOLD = 20;

    private LegacyThresholdYamlTestSupport()
    {
    }

    static void assertFreshJvm()
    {
        assertNull("This test requires a fresh JVM", DatabaseDescriptor.getRawConfig());
    }

    /**
     * Loads the test cassandra.yaml with the legacy thresholds added. The converters run while it is parsed,
     * before {@link DatabaseDescriptor} publishes the config.
     */
    static Config loadConfig()
    {
        try (InputStream input = LegacyThresholdYamlTestSupport.class.getResourceAsStream("/cassandra.yaml"))
        {
            assertNotNull("Missing test cassandra.yaml", input);
            Yaml yaml = new Yaml();
            Map<String, Object> config = yaml.load(input);
            config.put("table_count_warn_threshold", LEGACY_TABLE_THRESHOLD);
            config.put("keyspace_count_warn_threshold", LEGACY_KEYSPACE_THRESHOLD);

            Path file = Files.createTempFile("legacy-thresholds-cassandra", ".yaml");
            try
            {
                Files.write(file, yaml.dump(config).getBytes(UTF_8));
                return new YamlConfigurationLoader().loadConfig(file.toUri().toURL());
            }
            finally
            {
                Files.delete(file);
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    static void assertLegacyThresholdsConverted()
    {
        Config config = DatabaseDescriptor.getRawConfig();
        assertNotNull(config);
        assertEquals(LEGACY_TABLE_THRESHOLD - SchemaConstants.getLocalAndReplicatedSystemTableNames().size(),
                     config.tables_warn_threshold);
        assertEquals(LEGACY_KEYSPACE_THRESHOLD - SchemaConstants.getLocalAndReplicatedSystemKeyspaceNames().size(),
                     config.keyspaces_warn_threshold);
    }

    /**
     * The startup failure of CASSANDRA-21156: system.paxos declares {@link PaxosUncommittedIndex}, whose static
     * initializer needs the partitioner, so {@link SystemKeyspace} must first be initialized after the config is set.
     */
    static void assertSystemKeyspaceInitialized()
    {
        assertNotNull(DatabaseDescriptor.getPartitioner());
        TableMetadata paxos = SystemKeyspace.metadata().tables.getNullable(SystemKeyspace.PAXOS);
        assertNotNull(paxos);
        assertTrue("system.paxos must declare PaxosUncommittedIndex",
                   paxos.indexes.get(PaxosUncommittedIndex.indexMetadata().name).isPresent());
    }
}
