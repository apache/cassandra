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

import java.util.function.Supplier;

import org.junit.Test;

import static org.apache.cassandra.config.LegacyThresholdYamlTestSupport.assertFreshJvm;
import static org.apache.cassandra.config.LegacyThresholdYamlTestSupport.assertLegacyThresholdsConverted;
import static org.apache.cassandra.config.LegacyThresholdYamlTestSupport.assertSystemKeyspaceInitialized;

/**
 * Tool startup with a legacy {@code table_count_warn_threshold} must not initialize {@code SystemKeyspace}
 * (and so {@code PaxosUncommittedIndex}) before the partitioner is configured (CASSANDRA-21156).
 */
public class SystemKeyspaceToolYamlInitializationTest
{
    @Test
    public void testSystemKeyspaceAfterToolYamlInitialization()
    {
        assertFreshJvm();
        Supplier<Config> previous = Config.getOverrideLoadConfig();
        Config.setOverrideLoadConfig(LegacyThresholdYamlTestSupport::loadConfig);
        try
        {
            DatabaseDescriptor.toolInitialization();
            assertLegacyThresholdsConverted();
            assertSystemKeyspaceInitialized();
        }
        finally
        {
            Config.setOverrideLoadConfig(previous);
        }
    }
}
