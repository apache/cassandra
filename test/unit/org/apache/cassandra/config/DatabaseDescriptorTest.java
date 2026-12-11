/*
* Licensed to the Apache Software Foundation (ASF) under one
* or more contributor license agreements.  See the NOTICE file
* distributed with this work for additional information
* regarding copyright ownership.  The ASF licenses this file
* to you under the Apache License, Version 2.0 (the
* "License"); you may not use this file except in compliance
* with the License.  You may obtain a copy of the License at
*
*    http://www.apache.org/licenses/LICENSE-2.0
*
* Unless required by applicable law or agreed to in writing,
* software distributed under the License is distributed on an
* "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
* KIND, either express or implied.  See the License for the
* specific language governing permissions and limitations
* under the License.
*/
package org.apache.cassandra.config;

import java.io.IOException;
import java.net.Inet4Address;
import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.NetworkInterface;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.EnumSet;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.Set;
import java.util.function.Consumer;

import com.google.common.base.Throwables;

import org.assertj.core.api.Assertions;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.MockedStatic;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.security.EncryptionContext;
import org.apache.cassandra.security.EncryptionContextGenerator;
import org.apache.cassandra.utils.ClassLoadingTestNonAssignable;
import org.apache.cassandra.utils.ClassLoadingTestSupport;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_UNLIMITED_CONCURRENT_VALIDATIONS;
import static org.apache.cassandra.config.CassandraRelevantProperties.CONFIG_LOADER;
import static org.apache.cassandra.config.CassandraRelevantProperties.DTEST_IS_IN_JVM_DTEST;
import static org.apache.cassandra.config.CassandraRelevantProperties.PARTITIONER;
import static org.apache.cassandra.config.CassandraRelevantProperties.STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH;
import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.KIBIBYTES;
import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.MEBIBYTES;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mockStatic;

public class DatabaseDescriptorTest
{
    @BeforeClass
    public static void setupDatabaseDescriptor()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    // this came as a result of CASSANDRA-995
    @Test
    public void testConfigurationLoader() throws Exception
    {
        // By default, we should load from the yaml
        Config config = DatabaseDescriptor.loadConfig();
        assertEquals("Test Cluster", config.cluster_name);
        Keyspace.setInitialized();

        // Now try custom loader
        ConfigurationLoader testLoader = new TestLoader();
        CONFIG_LOADER.setString(testLoader.getClass().getName());

        config = DatabaseDescriptor.loadConfig();
        assertEquals("ConfigurationLoader Test", config.cluster_name);
    }

    public static class TestLoader implements ConfigurationLoader
    {
        public Config loadConfig() throws ConfigurationException
        {
            Config testConfig = new Config();
            testConfig.cluster_name = "ConfigurationLoader Test";
            return testConfig;
        }
    }

    static NetworkInterface suitableInterface = null;
    static boolean hasIPv4andIPv6 = false;

    /*
     * Server only accepts interfaces by name if they have a single address
     * OS X seems to always have an ipv4 and ipv6 address on all interfaces which means some tests fail
     * if not checked for and skipped
     */
    @BeforeClass
    public static void selectSuitableInterface() throws Exception {
        Enumeration<NetworkInterface> interfaces = NetworkInterface.getNetworkInterfaces();
        while(interfaces.hasMoreElements()) {
            NetworkInterface intf = interfaces.nextElement();

            System.out.println("Evaluating " + intf.getName());

            if (intf.isLoopback()) {
                suitableInterface = intf;

                boolean hasIPv4 = false;
                boolean hasIPv6 = false;
                Enumeration<InetAddress> addresses = suitableInterface.getInetAddresses();
                while (addresses.hasMoreElements()) {
                    if (addresses.nextElement() instanceof Inet6Address)
                        hasIPv6 = true;
                    else
                        hasIPv4 = true;
                }
                hasIPv4andIPv6 = hasIPv4 && hasIPv6;
                return;
            }
        }
    }

    @Test
    public void testCreateEndpointSnitchWrongTypeRejectedWithoutInitializing()
    {
        ClassLoadingTestSupport.assertNotInitialized(ClassLoadingTestNonAssignable.class);

        assertThatThrownBy(() -> DatabaseDescriptor.createEndpointSnitch(ClassLoadingTestNonAssignable.class.getName()))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("must extend or implement " + IEndpointSnitch.class.getName());

        assertThat(ClassLoadingTestSupport.wasInitialized(ClassLoadingTestNonAssignable.class)).isFalse();
    }

    @Test
    public void testCreateEndpointSnitchValidClassResolves()
    {
        IEndpointSnitch snitch = DatabaseDescriptor.createEndpointSnitch("SimpleSnitch");
        assertThat(snitch).isNotNull();
    }

    @Test
    public void testRpcInterface()
    {
        Config testConfig = DatabaseDescriptor.loadConfig();
        testConfig.rpc_interface = suitableInterface.getName();
        testConfig.rpc_address = null;
        DatabaseDescriptor.applyAddressConfig(testConfig);

        /*
         * Confirm ability to select between IPv4 and IPv6
         */
        if (hasIPv4andIPv6)
        {
            testConfig = DatabaseDescriptor.loadConfig();
            testConfig.rpc_interface = suitableInterface.getName();
            testConfig.rpc_address = null;
            testConfig.rpc_interface_prefer_ipv6 = true;
            DatabaseDescriptor.applyAddressConfig(testConfig);

            assertEquals(DatabaseDescriptor.getRpcAddress().getClass(), Inet6Address.class);

            testConfig = DatabaseDescriptor.loadConfig();
            testConfig.rpc_interface = suitableInterface.getName();
            testConfig.rpc_address = null;
            testConfig.rpc_interface_prefer_ipv6 = false;
            DatabaseDescriptor.applyAddressConfig(testConfig);

            assertEquals(DatabaseDescriptor.getRpcAddress().getClass(), Inet4Address.class);
        }
        else
        {
            /*
             * Confirm first address of interface is selected
             */
            assertEquals(DatabaseDescriptor.getRpcAddress(), suitableInterface.getInetAddresses().nextElement());
        }
    }

    @Test
    public void testListenInterface() throws Exception
    {
        Config testConfig = DatabaseDescriptor.loadConfig();
        testConfig.listen_interface = suitableInterface.getName();
        testConfig.listen_address = null;
        DatabaseDescriptor.applyAddressConfig(testConfig);

        /*
         * Confirm ability to select between IPv4 and IPv6
         */
        if (hasIPv4andIPv6)
        {
            testConfig = DatabaseDescriptor.loadConfig();
            testConfig.listen_interface = suitableInterface.getName();
            testConfig.listen_address = null;
            testConfig.listen_interface_prefer_ipv6 = true;
            DatabaseDescriptor.applyAddressConfig(testConfig);

            assertEquals(DatabaseDescriptor.getListenAddress().getClass(), Inet6Address.class);

            testConfig = DatabaseDescriptor.loadConfig();
            testConfig.listen_interface = suitableInterface.getName();
            testConfig.listen_address = null;
            testConfig.listen_interface_prefer_ipv6 = false;
            DatabaseDescriptor.applyAddressConfig(testConfig);

            assertEquals(DatabaseDescriptor.getListenAddress().getClass(), Inet4Address.class);
        }
        else
        {
            /*
             * Confirm first address of interface is selected
             */
            assertEquals(DatabaseDescriptor.getRpcAddress(), suitableInterface.getInetAddresses().nextElement());
        }
    }

    @Test
    public void testListenAddress() throws Exception
    {
        Config testConfig = DatabaseDescriptor.loadConfig();
        testConfig.listen_address = suitableInterface.getInterfaceAddresses().get(0).getAddress().getHostAddress();
        testConfig.listen_interface = null;
        DatabaseDescriptor.applyAddressConfig(testConfig);
    }

    @Test
    public void testRpcAddress()
    {
        Config testConfig = DatabaseDescriptor.loadConfig();
        testConfig.rpc_address = suitableInterface.getInterfaceAddresses().get(0).getAddress().getHostAddress();
        testConfig.rpc_interface = null;
        DatabaseDescriptor.applyAddressConfig(testConfig);

    }

    @Test
    public void testInvalidPartition() throws Exception
    {
        Config testConfig = DatabaseDescriptor.loadConfig();
        testConfig.partitioner = "ThisDoesNotExist";

        try
        {
            DatabaseDescriptor.applyPartitioner(testConfig);
            Assert.fail("Partition does not exist, so should fail");
        }
        catch (ConfigurationException e)
        {
            Assert.assertEquals("Invalid partitioner class ThisDoesNotExist", e.getMessage());
            Throwable cause = Throwables.getRootCause(e);
            Assert.assertNotNull("Unable to find root cause why partitioner was rejected", cause);
            // this is a bit implementation specific, so free to change; mostly here to make sure reason isn't lost
            Assert.assertEquals(ClassNotFoundException.class, cause.getClass());
            Assert.assertEquals("org.apache.cassandra.dht.ThisDoesNotExist", cause.getMessage());
        }
    }

    @Test
    public void testMalformedStartupClientOptionLimitFailsStartup()
    {
        // StartupMessage parses these per connection; a malformed value has to fail startup instead.
        try (WithProperties properties = new WithProperties().set(STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH, "1k"))
        {
            assertThatThrownBy(DatabaseDescriptor::validateStartupClientOptionLimits)
            .isInstanceOf(ConfigurationException.class)
            .hasMessageContaining(STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH.getKey())
            .hasMessageContaining("1k");
        }

        try (WithProperties properties = new WithProperties().set(STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH, "-1"))
        {
            DatabaseDescriptor.validateStartupClientOptionLimits();
        }
    }

    @Test
    public void testInvalidPartitionPropertyOverride() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(PARTITIONER, "ThisDoesNotExist"))
        {
            Config testConfig = DatabaseDescriptor.loadConfig();
            testConfig.partitioner = "Murmur3Partitioner";

            try
            {
                DatabaseDescriptor.applyPartitioner(testConfig);
                Assert.fail("Partition does not exist, so should fail");
            }
            catch (ConfigurationException e)
            {
                Assert.assertEquals("Invalid partitioner class ThisDoesNotExist", e.getMessage());
                Throwable cause = Throwables.getRootCause(e);
                Assert.assertNotNull("Unable to find root cause why partitioner was rejected", cause);
                // this is a bit implementation specific, so free to change; mostly here to make sure reason isn't lost
                Assert.assertEquals(ClassNotFoundException.class, cause.getClass());
                Assert.assertEquals("org.apache.cassandra.dht.ThisDoesNotExist", cause.getMessage());
            }
        }
    }

    @Test
    public void testTokensFromString()
    {
        assertTrue(DatabaseDescriptor.tokensFromString(null).isEmpty());
        Collection<String> tokens = DatabaseDescriptor.tokensFromString(" a,b ,c , d, f,g,h");
        assertEquals(7, tokens.size());
        assertTrue(tokens.containsAll(Arrays.asList(new String[]{"a", "b", "c", "d", "f", "g", "h"})));
    }

    @Test
    public void testExceptionsForInvalidConfigValues() {
        try
        {
            DatabaseDescriptor.setColumnIndexCacheSize(-1);
            fail("Should have received a IllegalArgumentException column_index_cache_size = -1");
        }
        catch (IllegalArgumentException ignored) { }
        Assert.assertEquals(2048, DatabaseDescriptor.getColumnIndexCacheSize());

        try
        {
            DatabaseDescriptor.setColumnIndexCacheSize(2 * 1024 * 1024);
            fail("Should have received a ConfigurationException column_index_cache_size= 2GiB");
        }
        catch (ConfigurationException ignored) { }
        Assert.assertEquals(2048, DatabaseDescriptor.getColumnIndexCacheSize());

        try
        {
            DatabaseDescriptor.setColumnIndexSizeInKiB(-5);
            fail("Should have received a IllegalArgumentException column_index_size = -5");
        }
        catch (IllegalArgumentException ignored) { }
        Assert.assertEquals(4096, DatabaseDescriptor.getColumnIndexSize(0));

        try
        {
            DatabaseDescriptor.setColumnIndexSizeInKiB(2 * 1024 * 1024);
            fail("Should have received a ConfigurationException column_index_size = 2GiB");
        }
        catch (ConfigurationException ignored) { }
        Assert.assertEquals(4096, DatabaseDescriptor.getColumnIndexSize(0));

        DatabaseDescriptor.setColumnIndexSizeInKiB(-1);  // set undefined
        Assert.assertEquals(8192, DatabaseDescriptor.getColumnIndexSize(8192));

        try
        {
            DatabaseDescriptor.setBatchSizeWarnThresholdInKiB(-1);
            fail("Should have received a IllegalArgumentException batch_size_warn_threshold = -1");
        }
        catch (IllegalArgumentException ignored) { }
        Assert.assertEquals(5120, DatabaseDescriptor.getBatchSizeWarnThreshold());

        try
        {
            DatabaseDescriptor.setBatchSizeWarnThresholdInKiB(2 * 1024 * 1024);
            fail("Should have received a ConfigurationException batch_size_warn_threshold = 2GiB");
        }
        catch (ConfigurationException ignored) { }
        Assert.assertEquals(5120, DatabaseDescriptor.getBatchSizeWarnThreshold());
    }

    @Test
    public void testWidenToLongInBytes() throws ConfigurationException
    {
        Config conf = DatabaseDescriptor.getRawConfig();
        int maxInt = Integer.MAX_VALUE - 1;
        long maxIntMebibytesAsBytes = (long) maxInt * 1024 * 1024;
        long maxIntKibibytesAsBytes = (long) maxInt * 1024;

        conf.min_free_space_per_drive = new DataStorageSpec.IntMebibytesBound(maxInt);
        Assert.assertEquals(maxIntMebibytesAsBytes, DatabaseDescriptor.getMinFreeSpacePerDriveInBytes());

        conf.max_hints_file_size = new DataStorageSpec.IntMebibytesBound(maxInt);
        Assert.assertEquals(maxIntMebibytesAsBytes, DatabaseDescriptor.getMaxHintsFileSize());

        DatabaseDescriptor.setBatchSizeFailThresholdInKiB(maxInt);
        Assert.assertEquals((maxIntKibibytesAsBytes), DatabaseDescriptor.getBatchSizeFailThreshold());
    }

    @Test
    public void testLowestAcceptableTimeouts() throws ConfigurationException
    {
        Config testConfig = new Config();

        DurationSpec.LongMillisecondsBound greaterThanLowestTimeout = new DurationSpec.LongMillisecondsBound(DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT.toMilliseconds() + 1);

        testConfig.read_request_timeout = greaterThanLowestTimeout;
        testConfig.range_request_timeout = greaterThanLowestTimeout;
        testConfig.write_request_timeout = greaterThanLowestTimeout;
        testConfig.truncate_request_timeout = greaterThanLowestTimeout;
        testConfig.cas_contention_timeout = greaterThanLowestTimeout;
        testConfig.counter_write_request_timeout = greaterThanLowestTimeout;
        testConfig.request_timeout = greaterThanLowestTimeout;

        assertEquals(testConfig.read_request_timeout, greaterThanLowestTimeout);
        assertEquals(testConfig.range_request_timeout, greaterThanLowestTimeout);
        assertEquals(testConfig.write_request_timeout, greaterThanLowestTimeout);
        assertEquals(testConfig.truncate_request_timeout, greaterThanLowestTimeout);
        assertEquals(testConfig.cas_contention_timeout, greaterThanLowestTimeout);
        assertEquals(testConfig.counter_write_request_timeout, greaterThanLowestTimeout);
        assertEquals(testConfig.request_timeout, greaterThanLowestTimeout);

        //set less than Lowest acceptable value
        DurationSpec.LongMillisecondsBound lowerThanLowestTimeout = new DurationSpec.LongMillisecondsBound(DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT.toMilliseconds() - 1);

        testConfig.read_request_timeout = lowerThanLowestTimeout;
        testConfig.range_request_timeout = lowerThanLowestTimeout;
        testConfig.write_request_timeout = lowerThanLowestTimeout;
        testConfig.truncate_request_timeout = lowerThanLowestTimeout;
        testConfig.cas_contention_timeout = lowerThanLowestTimeout;
        testConfig.counter_write_request_timeout = lowerThanLowestTimeout;
        testConfig.request_timeout = lowerThanLowestTimeout;

        DatabaseDescriptor.checkForLowestAcceptedTimeouts(testConfig);

        assertEquals(testConfig.read_request_timeout, DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT);
        assertEquals(testConfig.range_request_timeout, DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT);
        assertEquals(testConfig.write_request_timeout, DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT);
        assertEquals(testConfig.truncate_request_timeout, DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT);
        assertEquals(testConfig.cas_contention_timeout, DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT);
        assertEquals(testConfig.counter_write_request_timeout, DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT);
        assertEquals(testConfig.request_timeout, DatabaseDescriptor.LOWEST_ACCEPTED_TIMEOUT);
    }

    @Test
    public void testRepairSessionMemorySizeToggles()
    {
        int previousSize = DatabaseDescriptor.getRepairSessionSpaceInMiB();
        try
        {
            Assert.assertEquals((Runtime.getRuntime().maxMemory() / (1024 * 1024) / 16),
                                DatabaseDescriptor.getRepairSessionSpaceInMiB());

            int targetSize = (int) (Runtime.getRuntime().maxMemory() / (1024 * 1024) / 4) + 1;

            DatabaseDescriptor.setRepairSessionSpaceInMiB(targetSize);
            Assert.assertEquals(targetSize, DatabaseDescriptor.getRepairSessionSpaceInMiB());

            DatabaseDescriptor.setRepairSessionSpaceInMiB(10);
            Assert.assertEquals(10, DatabaseDescriptor.getRepairSessionSpaceInMiB());

            try
            {
                DatabaseDescriptor.setRepairSessionSpaceInMiB(0);
                fail("Should have received a ConfigurationException for depth of 0");
            }
            catch (ConfigurationException ignored) { }

            Assert.assertEquals(10, DatabaseDescriptor.getRepairSessionSpaceInMiB());
        }
        finally
        {
            DatabaseDescriptor.setRepairSessionSpaceInMiB(previousSize);
        }
    }

    @Test
    public void testRepairSessionSizeToggles()
    {
        int previousDepth = DatabaseDescriptor.getRepairSessionMaxTreeDepth();
        try
        {
            Assert.assertEquals(20, DatabaseDescriptor.getRepairSessionMaxTreeDepth());
            DatabaseDescriptor.setRepairSessionMaxTreeDepth(10);
            Assert.assertEquals(10, DatabaseDescriptor.getRepairSessionMaxTreeDepth());

            try
            {
                DatabaseDescriptor.setRepairSessionMaxTreeDepth(9);
                fail("Should have received a ConfigurationException for depth of 9");
            }
            catch (ConfigurationException ignored) { }
            Assert.assertEquals(10, DatabaseDescriptor.getRepairSessionMaxTreeDepth());

            try
            {
                DatabaseDescriptor.setRepairSessionMaxTreeDepth(-20);
                fail("Should have received a ConfigurationException for depth of -20");
            }
            catch (ConfigurationException ignored) { }
            Assert.assertEquals(10, DatabaseDescriptor.getRepairSessionMaxTreeDepth());

            DatabaseDescriptor.setRepairSessionMaxTreeDepth(22);
            Assert.assertEquals(22, DatabaseDescriptor.getRepairSessionMaxTreeDepth());
        }
        finally
        {
            DatabaseDescriptor.setRepairSessionMaxTreeDepth(previousDepth);
        }
    }

    @Test
    public void testCalculateDefaultSpaceInMiB()
    {
        // check prefered size is used for a small storage volume
        int preferredInMiB = 667;
        int numerator = 2;
        int denominator = 3;
        int spaceInBytes = 999 * 1024 * 1024;

        assertEquals(666, // total size is less than preferred, so return lower limit
                     DatabaseDescriptor.calculateDefaultSpaceInMiB("type", "/path", "setting_name", preferredInMiB, spaceInBytes, numerator, denominator));

        // check preferred size is used for a small storage volume
        preferredInMiB = 100;
        numerator = 1;
        denominator = 3;
        spaceInBytes = 999 * 1024 * 1024;

        assertEquals(100, // total size is more than preferred so keep the configured limit
                     DatabaseDescriptor.calculateDefaultSpaceInMiB("type", "/path", "setting_name", preferredInMiB, spaceInBytes, numerator, denominator));
    }

    @Test
    public void testZeroMemtableOffheapSpaceRejectedForOffheapAllocationTypes()
    {
        // off-heap allocators must not be configured with an off-heap space of 0
        for (Config.MemtableAllocationType type : EnumSet.of(Config.MemtableAllocationType.offheap_buffers,
                                                            Config.MemtableAllocationType.offheap_objects))
        {
            Config conf = new Config();
            conf.memtable_allocation_type = type;
            conf.memtable_offheap_space = new DataStorageSpec.IntMebibytesBound(0);

            assertThatExceptionOfType(ConfigurationException.class)
                .isThrownBy(() -> DatabaseDescriptor.applyMemtableSpace(conf))
                .withMessageContaining("memtable_offheap_space must be positive")
                .withMessageContaining(type.toString());
        }
    }

    @Test
    public void testZeroMemtableOffheapSpaceAllowedForHeapAllocationTypes()
    {
        for (Config.MemtableAllocationType type : EnumSet.of(Config.MemtableAllocationType.heap_buffers,
                                                             Config.MemtableAllocationType.unslabbed_heap_buffers,
                                                             Config.MemtableAllocationType.unslabbed_heap_buffers_logged))
        {
            Config conf = new Config();
            conf.memtable_allocation_type = type;
            conf.memtable_offheap_space = new DataStorageSpec.IntMebibytesBound(0);

            DatabaseDescriptor.applyMemtableSpace(conf);
            assertThat(conf.memtable_heap_space.toMebibytes()).isGreaterThan(0);
        }
    }

    @Test
    public void testZeroMemtableHeapSpaceIsRejected()
    {
        Config conf = new Config();
        conf.memtable_heap_space = new DataStorageSpec.IntMebibytesBound(0);

        assertThatExceptionOfType(ConfigurationException.class)
            .isThrownBy(() -> DatabaseDescriptor.applyMemtableSpace(conf))
            .withMessageContaining("memtable_heap_space must be positive");
    }

    @Test
    public void testConcurrentValidations()
    {
        Config conf = new Config();
        conf.concurrent_compactors = 8;
        // if concurrent_validations is < 1 (including being unset) it should default to concurrent_compactors
        assertThat(conf.concurrent_validations).isLessThan(1);
        DatabaseDescriptor.applyConcurrentValidations(conf);
        assertThat(conf.concurrent_validations).isEqualTo(conf.concurrent_compactors);

        // otherwise, it must be <= concurrent_compactors
        conf.concurrent_validations = conf.concurrent_compactors + 1;
        try
        {
            DatabaseDescriptor.applyConcurrentValidations(conf);
            fail("Expected exception");
        }
        catch (ConfigurationException e)
        {
            assertThat(e.getMessage()).isEqualTo("To set concurrent_validations > concurrent_compactors, " +
                                                 "set the system property -D" + ALLOW_UNLIMITED_CONCURRENT_VALIDATIONS.getKey() + "=true");
        }

        // unless we disable that check (done with a system property at startup or via JMX)
        DatabaseDescriptor.allowUnlimitedConcurrentValidations = true;
        conf.concurrent_validations = conf.concurrent_compactors + 1;
        DatabaseDescriptor.applyConcurrentValidations(conf);
        assertThat(conf.concurrent_validations).isEqualTo(conf.concurrent_compactors + 1);
    }

    @Test
    public void testRepairCommandPoolSize()
    {
        Config conf = new Config();
        conf.concurrent_validations = 3;
        // if repair_command_pool_size is < 1 (including being unset) it should default to concurrent_validations
        assertThat(conf.repair_command_pool_size).isLessThan(1);
        DatabaseDescriptor.applyRepairCommandPoolSize(conf);
        assertThat(conf.repair_command_pool_size).isEqualTo(conf.concurrent_validations);

        // but it can be overridden
        conf.repair_command_pool_size = conf.concurrent_validations + 1;
        DatabaseDescriptor.applyRepairCommandPoolSize(conf);
        assertThat(conf.repair_command_pool_size).isEqualTo(conf.concurrent_validations + 1);
    }

    @Test
    public void testApplyTokensConfigInitialTokensSetNumTokensSetAndDoesMatch()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.initial_token = "0,256,1024";
        config.num_tokens = 3;

        try
        {
            DatabaseDescriptor.applyTokensConfig(config);
            Assert.assertEquals(Integer.valueOf(3), config.num_tokens);
            Assert.assertEquals(3, DatabaseDescriptor.tokensFromString(config.initial_token).size());
        }
        catch (ConfigurationException e)
        {
            Assert.fail("number of tokens in initial_token=0,256,1024 does not match num_tokens = 3");
        }
    }

    @Test
    public void testApplyTokensConfigInitialTokensSetNumTokensSetAndDoesntMatch()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.initial_token = "0,256,1024";
        config.num_tokens = 10;

        try
        {
            DatabaseDescriptor.applyTokensConfig(config);

            Assert.fail("initial_token = 0,256,1024 and num_tokens = 10 but applyTokensConfig() did not fail!");
        }
        catch (ConfigurationException ex)
        {
            Assert.assertEquals("The number of initial tokens (by initial_token) specified (3) is different from num_tokens value (10)",
                                ex.getMessage());
        }
    }

    @Test
    public void testApplyTokensConfigInitialTokensSetNumTokensNotSet()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.initial_token = "0,256,1024";

        try
        {
            DatabaseDescriptor.applyTokensConfig(config);
            Assert.fail("setting initial_token and not setting num_tokens is invalid");
        }
        catch (ConfigurationException ex)
        {
            Assert.assertEquals("initial_token was set but num_tokens is not!", ex.getMessage());
        }
    }

    @Test
    public void testUpperBoundStreamingConfigOnStartup()
    {
        Config config = DatabaseDescriptor.loadConfig();

        String expectedMsg = "Invalid value of entire_sstable_stream_throughput_outbound:";
        config.entire_sstable_stream_throughput_outbound = new DataRateSpec.LongBytesPerSecondBound(Integer.MAX_VALUE, DataRateSpec.DataRateUnit.MEBIBYTES_PER_SECOND);
        validateProperty(expectedMsg);

        expectedMsg = "Invalid value of entire_sstable_stream_throughput_outbound:";
        config.entire_sstable_inter_dc_stream_throughput_outbound = new DataRateSpec.LongBytesPerSecondBound(Integer.MAX_VALUE, DataRateSpec.DataRateUnit.MEBIBYTES_PER_SECOND);
        validateProperty(expectedMsg);

        expectedMsg = "Invalid value of stream_throughput_outbound:";
        config.stream_throughput_outbound = new DataRateSpec.LongBytesPerSecondBound(Integer.MAX_VALUE * 125_000L);
        validateProperty(expectedMsg);

        expectedMsg = "Invalid value of inter_dc_stream_throughput_outbound:";
        config.inter_dc_stream_throughput_outbound = new DataRateSpec.LongBytesPerSecondBound(Integer.MAX_VALUE * 125_000L);
        validateProperty(expectedMsg);

        expectedMsg = "compaction_throughput:";
        config.compaction_throughput = new DataRateSpec.LongBytesPerSecondBound(Integer.MAX_VALUE, DataRateSpec.DataRateUnit.MEBIBYTES_PER_SECOND);
        validateProperty(expectedMsg);
    }

    private static void validateProperty(String expectedMsg)
    {
        try
        {
            DatabaseDescriptor.validateUpperBoundStreamingConfig();
        }
        catch (ConfigurationException ex)
        {
            Assert.assertEquals(expectedMsg, ex.getMessage());
        }
    }

    @Test
    public void testApplyTokensConfigInitialTokensNotSetNumTokensSet()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.num_tokens = 3;

        DatabaseDescriptor.applyTokensConfig(config);

        Assert.assertEquals(Integer.valueOf(3), config.num_tokens);
        Assert.assertTrue(DatabaseDescriptor.tokensFromString(config.initial_token).isEmpty());
    }

    @Test
    public void testApplyTokensConfigInitialTokensNotSetNumTokensNotSet()
    {
        Config config = DatabaseDescriptor.loadConfig();
        DatabaseDescriptor.applyTokensConfig(config);

        Assert.assertEquals(Integer.valueOf(1), config.num_tokens);
        Assert.assertTrue(DatabaseDescriptor.tokensFromString(config.initial_token).isEmpty());
    }

    @Test
    public void testApplyTokensConfigInitialTokensOneNumTokensNotSet()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.initial_token = "123";
        config.num_tokens = null;

        DatabaseDescriptor.applyTokensConfig(config);

        Assert.assertEquals(Integer.valueOf(1), config.num_tokens);
        Assert.assertEquals(1, DatabaseDescriptor.tokensFromString(config.initial_token).size());
    }

    @Test
    public void testDenylistInvalidValuesRejected()
    {
        DatabaseDescriptor.loadConfig();

        expectIllegalArgumentException(DatabaseDescriptor::setDenylistRefreshSeconds, 0, "denylist_refresh must be a positive integer.");
        expectIllegalArgumentException(DatabaseDescriptor::setDenylistRefreshSeconds, -1, "denylist_refresh must be a positive integer.");
        expectIllegalArgumentException(DatabaseDescriptor::setDenylistMaxKeysPerTable, 0, "denylist_max_keys_per_table must be a positive integer.");
        expectIllegalArgumentException(DatabaseDescriptor::setDenylistMaxKeysPerTable, -1, "denylist_max_keys_per_table must be a positive integer.");
        expectIllegalArgumentException(DatabaseDescriptor::setDenylistMaxKeysTotal, 0, "denylist_max_keys_total must be a positive integer.");
        expectIllegalArgumentException(DatabaseDescriptor::setDenylistMaxKeysTotal, -1, "denylist_max_keys_total must be a positive integer.");
    }

    private void expectIllegalArgumentException(Consumer<Integer> c, int val, String expectedMessage)
    {
        assertThatThrownBy(() -> c.accept(val))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining(expectedMessage);
    }

    // coordinator read
    @Test
    public void testClientLargeReadWarnGreaterThanAbort()
    {
        Config conf = new Config();
        conf.coordinator_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.coordinator_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(1, KIBIBYTES);
        Assertions.assertThatThrownBy(() -> DatabaseDescriptor.applyThresholdsValidations(conf))
                  .isInstanceOf(ConfigurationException.class)
                  .hasMessage("coordinator_read_size_fail_threshold (1KiB) must be greater than or equal to coordinator_read_size_warn_threshold (2KiB)");
    }

    @Test
    public void testClientLargeReadWarnEqAbort()
    {
        Config conf = new Config();
        conf.coordinator_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.coordinator_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testClientLargeReadWarnEnabledAbortDisabled()
    {
        Config conf = new Config();
        conf.coordinator_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.coordinator_read_size_fail_threshold = null;
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testClientLargeReadAbortEnabledWarnDisabled()
    {
        Config conf = new Config();
        conf.coordinator_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(0, KIBIBYTES);
        conf.coordinator_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    // local read

    @Test
    public void testLocalLargeReadWarnGreaterThanAbort()
    {
        Config conf = new Config();
        conf.local_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.local_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(1, KIBIBYTES);
        Assertions.assertThatThrownBy(() -> DatabaseDescriptor.applyThresholdsValidations(conf))
                  .isInstanceOf(ConfigurationException.class)
                  .hasMessage("local_read_size_fail_threshold (1KiB) must be greater than or equal to local_read_size_warn_threshold (2KiB)");
    }

    @Test
    public void testLocalLargeReadWarnEqAbort()
    {
        Config conf = new Config();
        conf.local_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.local_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testLocalLargeReadWarnEnabledAbortDisabled()
    {
        Config conf = new Config();
        conf.local_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.local_read_size_fail_threshold = null;
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testLocalLargeReadAbortEnabledWarnDisabled()
    {
        Config conf = new Config();
        conf.local_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(0, KIBIBYTES);
        conf.local_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    // row index entry

    @Test
    public void testRowIndexSizeWarnGreaterThanAbort()
    {
        Config conf = new Config();
        conf.row_index_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.row_index_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(1, KIBIBYTES);
        Assertions.assertThatThrownBy(() -> DatabaseDescriptor.applyThresholdsValidations(conf))
                  .isInstanceOf(ConfigurationException.class)
                  .hasMessage("row_index_read_size_fail_threshold (1KiB) must be greater than or equal to row_index_read_size_warn_threshold (2KiB)");
    }

    @Test
    public void testRowIndexSizeWarnEqAbort()
    {
        Config conf = new Config();
        conf.row_index_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.row_index_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testRowIndexSizeWarnEnabledAbortDisabled()
    {
        Config conf = new Config();
        conf.row_index_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        conf.row_index_read_size_fail_threshold = null;
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testGracefulDisconnectDefaults()
    {
        Config config = new Config();
        Assertions.assertThat(config.graceful_disconnect_enabled).as("Graceful disconnect should be disabled by default").isFalse();
        Assertions.assertThat(config.graceful_disconnect_grace_period.toMilliseconds())
                  .as("Default graceful_disconnect_grace_period should be longer than the default native_transport_timeout")
                  .isEqualTo(15000)
                  .isGreaterThan(config.native_transport_timeout.toMilliseconds());
    }

    @Test
    public void testGracefulDisconnectGracePeriodValidatedFromYaml()
    {
        Config config = new Config();
        config.graceful_disconnect_enabled = true;

        config.graceful_disconnect_grace_period = new DurationSpec.LongMillisecondsBound("0ms");
        assertThatThrownBy(() -> DatabaseDescriptor.validateGracefulDisconnectConfig(config))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("graceful_disconnect_grace_period must be positive");

        // Shorter than native_transport_timeout is allowed, only warned about.
        config.graceful_disconnect_grace_period = new DurationSpec.LongMillisecondsBound("5s");
        DatabaseDescriptor.validateGracefulDisconnectConfig(config);
    }

    @Test
    public void testGracefulDisconnectGracePeriod()
    {
        long originalValue = DatabaseDescriptor.getGracefulDisconnectGracePeriod();
        try
        {
            DatabaseDescriptor.setGracefulDisconnectGracePeriod(3000);
            Assertions.assertThat(DatabaseDescriptor.getGracefulDisconnectGracePeriod()).as("graceful_disconnect_grace_period should be updated to 3000").isEqualTo(3000);
            Assertions.assertThatThrownBy(() -> DatabaseDescriptor.setGracefulDisconnectGracePeriod(0)).isInstanceOf(IllegalArgumentException.class);
            Assertions.assertThatThrownBy(() -> DatabaseDescriptor.setGracefulDisconnectGracePeriod(-10)).isInstanceOf(IllegalArgumentException.class);
        }
        finally
        {
            DatabaseDescriptor.setGracefulDisconnectGracePeriod(originalValue);
        }
    }

    @Test
    public void testRowIndexSizeAbortEnabledWarnDisabled()
    {
        Config conf = new Config();
        conf.row_index_read_size_warn_threshold = new DataStorageSpec.LongBytesBound(0, KIBIBYTES);
        conf.row_index_read_size_fail_threshold = new DataStorageSpec.LongBytesBound(2, KIBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    // write thresholds
    @Test
    public void testWriteSizeWarnThresholdEnabled()
    {
        Config conf = new Config();
        conf.write_size_warn_threshold = new DataStorageSpec.LongBytesBound(10, MEBIBYTES);
        conf.write_thresholds_enabled = true;
        DatabaseDescriptor.setWriteSizeWarnThreshold(conf.write_size_warn_threshold);
        DatabaseDescriptor.setWriteThresholdsEnabled(conf.write_thresholds_enabled);
        assertThat(DatabaseDescriptor.getWriteSizeWarnThreshold()).isEqualTo(conf.write_size_warn_threshold);
        assertThat(DatabaseDescriptor.getWriteThresholdsEnabled()).isTrue();
    }

    @Test
    public void testWriteSizeWarnThresholdDisabled()
    {
        Config conf = new Config();
        conf.write_size_warn_threshold = null;
        conf.write_thresholds_enabled = false;
        DatabaseDescriptor.setWriteSizeWarnThreshold(conf.write_size_warn_threshold);
        DatabaseDescriptor.setWriteThresholdsEnabled(conf.write_thresholds_enabled);
        assertThat(DatabaseDescriptor.getWriteSizeWarnThreshold()).isNull();
        assertThat(DatabaseDescriptor.getWriteThresholdsEnabled()).isFalse();
    }

    @Test
    public void testWriteTombstoneWarnThresholdEnabled()
    {
        Config conf = new Config();
        conf.write_tombstone_warn_threshold = 1000;
        conf.write_thresholds_enabled = true;
        DatabaseDescriptor.setWriteTombstoneWarnThreshold(conf.write_tombstone_warn_threshold);
        DatabaseDescriptor.setWriteThresholdsEnabled(conf.write_thresholds_enabled);
        assertThat(DatabaseDescriptor.getWriteTombstoneWarnThreshold()).isEqualTo(1000);
        assertThat(DatabaseDescriptor.getWriteThresholdsEnabled()).isTrue();
    }

    @Test
    public void testWriteTombstoneWarnThresholdDisabled()
    {
        Config conf = new Config();
        conf.write_tombstone_warn_threshold = -1;
        conf.write_thresholds_enabled = false;
        DatabaseDescriptor.setWriteTombstoneWarnThreshold(conf.write_tombstone_warn_threshold);
        DatabaseDescriptor.setWriteThresholdsEnabled(conf.write_thresholds_enabled);
        assertThat(DatabaseDescriptor.getWriteTombstoneWarnThreshold()).isEqualTo(-1);
        assertThat(DatabaseDescriptor.getWriteThresholdsEnabled()).isFalse();
    }

    @Test
    public void testWriteThresholdsCanBeSetIndependently()
    {
        Config conf = new Config();
        // Set size threshold only
        conf.write_size_warn_threshold = new DataStorageSpec.LongBytesBound(5, MEBIBYTES);
        conf.write_tombstone_warn_threshold = -1;
        conf.write_thresholds_enabled = true;
        DatabaseDescriptor.setWriteSizeWarnThreshold(conf.write_size_warn_threshold);
        DatabaseDescriptor.setWriteTombstoneWarnThreshold(conf.write_tombstone_warn_threshold);
        DatabaseDescriptor.setWriteThresholdsEnabled(conf.write_thresholds_enabled);
        assertThat(DatabaseDescriptor.getWriteSizeWarnThreshold()).isEqualTo(conf.write_size_warn_threshold);
        assertThat(DatabaseDescriptor.getWriteTombstoneWarnThreshold()).isEqualTo(-1);

        // Set tombstone threshold only
        conf.write_size_warn_threshold = null;
        conf.write_tombstone_warn_threshold = 500;
        DatabaseDescriptor.setWriteSizeWarnThreshold(conf.write_size_warn_threshold);
        DatabaseDescriptor.setWriteTombstoneWarnThreshold(conf.write_tombstone_warn_threshold);
        assertThat(DatabaseDescriptor.getWriteSizeWarnThreshold()).isNull();
        assertThat(DatabaseDescriptor.getWriteTombstoneWarnThreshold()).isEqualTo(500);
    }

    @Test
    public void testWriteSizeWarnThresholdValidation()
    {
        Config conf = new Config();

        // Error: warn < min
        conf.write_size_warn_threshold = new DataStorageSpec.LongBytesBound(1, MEBIBYTES);
        conf.min_tracked_partition_size = new DataStorageSpec.LongBytesBound(5, MEBIBYTES);
        assertThatThrownBy(() -> DatabaseDescriptor.applyThresholdsValidations(conf))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("write_size_warn_threshold (1MiB) cannot be less than min_tracked_partition_size (5MiB)");

        // Valid: warn == min
        conf.write_size_warn_threshold = new DataStorageSpec.LongBytesBound(5, MEBIBYTES);
        conf.min_tracked_partition_size = new DataStorageSpec.LongBytesBound(5, MEBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);

        // Valid: warn > min
        conf.write_size_warn_threshold = new DataStorageSpec.LongBytesBound(10, MEBIBYTES);
        conf.min_tracked_partition_size = new DataStorageSpec.LongBytesBound(5, MEBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);

        // Valid: null values
        conf.write_size_warn_threshold = null;
        conf.min_tracked_partition_size = new DataStorageSpec.LongBytesBound(5, MEBIBYTES);
        DatabaseDescriptor.applyThresholdsValidations(conf);

        conf.write_size_warn_threshold = new DataStorageSpec.LongBytesBound(10, MEBIBYTES);
        conf.min_tracked_partition_size = null;
        DatabaseDescriptor.applyThresholdsValidations(conf);

        conf.write_size_warn_threshold = null;
        conf.min_tracked_partition_size = null;
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testWriteTombstoneWarnThresholdValidation()
    {
        Config conf = new Config();

        // Error: threshold < -1
        conf.write_tombstone_warn_threshold = -2;
        conf.min_tracked_partition_tombstone_count = 100;
        assertThatThrownBy(() -> DatabaseDescriptor.applyThresholdsValidations(conf))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("write_tombstone_warn_threshold (-2) must be -1 (disabled) or >= 0");

        // Valid: threshold == -1 (disabled)
        conf.write_tombstone_warn_threshold = -1;
        conf.min_tracked_partition_tombstone_count = 100;
        DatabaseDescriptor.applyThresholdsValidations(conf);

        // Error: warn < min
        conf.write_tombstone_warn_threshold = 50;
        conf.min_tracked_partition_tombstone_count = 100;
        assertThatThrownBy(() -> DatabaseDescriptor.applyThresholdsValidations(conf))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining("write_tombstone_warn_threshold (50) cannot be less than min_tracked_partition_tombstone_count (100)");

        // Valid: warn == min
        conf.write_tombstone_warn_threshold = 100;
        conf.min_tracked_partition_tombstone_count = 100;
        DatabaseDescriptor.applyThresholdsValidations(conf);

        // Valid: warn > min
        conf.write_tombstone_warn_threshold = 200;
        conf.min_tracked_partition_tombstone_count = 100;
        DatabaseDescriptor.applyThresholdsValidations(conf);
    }

    @Test
    public void testDefaultSslContextFactoryConfiguration()
    {
        Config config = DatabaseDescriptor.loadConfig();
        Assert.assertEquals("org.apache.cassandra.security.DefaultSslContextFactory",
                            config.client_encryption_options.ssl_context_factory.class_name);
        Assert.assertTrue(config.client_encryption_options.ssl_context_factory.parameters.isEmpty());
        Assert.assertEquals("org.apache.cassandra.security.DefaultSslContextFactory",
                            config.server_encryption_options.ssl_context_factory.class_name);
        Assert.assertTrue(config.server_encryption_options.ssl_context_factory.parameters.isEmpty());
    }

    @Test (expected = IllegalArgumentException.class)
    public void testInvalidSub1DefaultRFs() throws IllegalArgumentException
    {
        DatabaseDescriptor.setDefaultKeyspaceRF(0);
    }

    @Test
    public void testCommitLogDiskAccessMode() throws IOException
    {
        ParameterizedClass savedCompression = DatabaseDescriptor.getCommitLogCompression();
        EncryptionContext savedEncryptionContexg = DatabaseDescriptor.getEncryptionContext();
        Config.DiskAccessMode savedCommitLogDOS = DatabaseDescriptor.getCommitLogWriteDiskAccessMode();
        String savedCommitLogLocation = DatabaseDescriptor.getCommitLogLocation();

        try
        {
            // block size available
            DatabaseDescriptor.setCommitLogLocation(Files.createTempDirectory("testCommitLogDiskAccessMode").toString());

            // no encryption or compression
            DatabaseDescriptor.setCommitLogCompression(null);
            DatabaseDescriptor.setEncryptionContext(null);
            DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.spinning;
            assertCommitLogDiskAccessModes(Config.DiskAccessMode.mmap, Config.DiskAccessMode.mmap, Config.DiskAccessMode.mmap, Config.DiskAccessMode.direct);
            DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.ssd;
            assertCommitLogDiskAccessModes(Config.DiskAccessMode.mmap, Config.DiskAccessMode.direct, Config.DiskAccessMode.mmap, Config.DiskAccessMode.direct);

            // compression enabled
            DatabaseDescriptor.setCommitLogCompression(new ParameterizedClass("LZ4Compressor", null));
            DatabaseDescriptor.setEncryptionContext(null);
            DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.spinning;
            assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);
            DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.ssd;
            assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);

            // encryption enabled
            DatabaseDescriptor.setCommitLogCompression(null);
            DatabaseDescriptor.setEncryptionContext(new EncryptionContext(EncryptionContextGenerator.createEncryptionOptions()));
            DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.spinning;
            assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);
            DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.ssd;
            assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);

            // block size not available
            try (MockedStatic<FileUtils> fileUtilsMock = mockStatic(FileUtils.class);
                 MockedStatic<PathUtils> pathUtilsMock = mockStatic(PathUtils.class))
            {
                pathUtilsMock.when(() -> PathUtils.createDirectoriesIfNotExists(any())).thenAnswer(invocation -> null);
                fileUtilsMock.when(() -> FileUtils.getBlockSize(any())).thenThrow(new RuntimeException("unable to get block size"));

                // no encryption or compression
                DatabaseDescriptor.setCommitLogCompression(null);
                DatabaseDescriptor.setEncryptionContext(null);
                DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.spinning;
                assertCommitLogDiskAccessModes(Config.DiskAccessMode.mmap, Config.DiskAccessMode.mmap, Config.DiskAccessMode.mmap);
                DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.ssd;
                assertCommitLogDiskAccessModes(Config.DiskAccessMode.mmap, Config.DiskAccessMode.mmap, Config.DiskAccessMode.mmap);

                // compression enabled
                DatabaseDescriptor.setCommitLogCompression(new ParameterizedClass("LZ4Compressor", null));
                DatabaseDescriptor.setEncryptionContext(null);
                DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.spinning;
                assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);
                DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.ssd;
                assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);

                // encryption enabled
                DatabaseDescriptor.setCommitLogCompression(null);
                DatabaseDescriptor.setEncryptionContext(new EncryptionContext(EncryptionContextGenerator.createEncryptionOptions()));
                DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.spinning;
                assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);
                DatabaseDescriptor.getRawConfig().disk_optimization_strategy = Config.DiskOptimizationStrategy.ssd;
                assertCommitLogDiskAccessModes(Config.DiskAccessMode.standard, Config.DiskAccessMode.standard, Config.DiskAccessMode.standard);
            }
        }
        finally
        {
            DatabaseDescriptor.setCommitLogCompression(savedCompression);
            DatabaseDescriptor.setEncryptionContext(savedEncryptionContexg);
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(savedCommitLogDOS);
            DatabaseDescriptor.setCommitLogLocation(savedCommitLogLocation);
        }
    }

    private void assertCommitLogDiskAccessModes(Config.DiskAccessMode expectedLegacy, Config.DiskAccessMode expectedAuto, Config.DiskAccessMode... allowedModesArray)
    {
        EnumSet<Config.DiskAccessMode> allowedModes = EnumSet.copyOf(Arrays.asList(allowedModesArray));
        allowedModes.add(Config.DiskAccessMode.legacy);
        allowedModes.add(Config.DiskAccessMode.auto);

        EnumSet<Config.DiskAccessMode> disallowedModes = EnumSet.complementOf(allowedModes);

        for (Config.DiskAccessMode mode : disallowedModes)
        {
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(mode);
            assertThatExceptionOfType(ConfigurationException.class).isThrownBy(DatabaseDescriptor::initializeCommitLogDiskAccessMode);
        }

        for (Config.DiskAccessMode mode : allowedModes)
        {
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(mode);
            DatabaseDescriptor.initializeCommitLogDiskAccessMode();
            boolean changed = DatabaseDescriptor.getCommitLogWriteDiskAccessMode() != mode;
            assertThat(changed).isEqualTo(mode == Config.DiskAccessMode.legacy || mode == Config.DiskAccessMode.auto);
            if (mode == Config.DiskAccessMode.legacy)
                assertThat(DatabaseDescriptor.getCommitLogWriteDiskAccessMode()).isEqualTo(expectedLegacy);
            else if (mode == Config.DiskAccessMode.auto)
                assertThat(DatabaseDescriptor.getCommitLogWriteDiskAccessMode()).isEqualTo(expectedAuto);
            else
                assertThat(DatabaseDescriptor.getCommitLogWriteDiskAccessMode()).isEqualTo(mode);
        }
    }

    @Test
    public void testMaxValueSize()
    {
        Config config = DatabaseDescriptor.loadConfig();
        Assert.assertEquals(config.max_value_size.toMebibytes() * 1024 * 1024, DatabaseDescriptor.getMaxValueSize());
    }

    @Test
    public void testInitializeBackgroundWriteDiskAccessModeRejectsZeroBufferSize()
    {
        Config conf = DatabaseDescriptor.getRawConfig();
        Config.DiskAccessMode savedMode = conf.background_write_disk_access_mode;
        DataStorageSpec.IntKibibytesBound savedBufferSize = conf.direct_write_buffer_size;
        try
        {
            conf.background_write_disk_access_mode = Config.DiskAccessMode.direct;
            conf.direct_write_buffer_size = new DataStorageSpec.IntKibibytesBound("0KiB");

            try
            {
                DatabaseDescriptor.initializeBackgroundWriteDiskAccessMode();
                fail("expected ConfigurationException for direct_write_buffer_size == 0");
            }
            catch (ConfigurationException expected)
            {
                Assert.assertTrue("expected message to mention direct_write_buffer_size, got: " + expected.getMessage(),
                                  expected.getMessage().contains("direct_write_buffer_size"));
            }
        }
        finally
        {
            conf.background_write_disk_access_mode = savedMode;
            conf.direct_write_buffer_size = savedBufferSize;
        }
    }

    @Test
    public void testInitializeBackgroundWriteDiskAccessModeRejectsUnsupportedModes()
    {
        // Everything outside standard/direct must be rejected, including 'auto': it has no
        // Direct I/O auto-detection for background writes yet, so it must fail rather than
        // silently resolving to standard (unlike commitlog_disk_access_mode).
        Config conf = DatabaseDescriptor.getRawConfig();
        Config.DiskAccessMode savedMode = conf.background_write_disk_access_mode;
        try
        {
            EnumSet<Config.DiskAccessMode> supported = EnumSet.of(Config.DiskAccessMode.standard,
                                                                  Config.DiskAccessMode.direct);
            for (Config.DiskAccessMode mode : EnumSet.complementOf(supported))
            {
                conf.background_write_disk_access_mode = mode;
                assertThatExceptionOfType(ConfigurationException.class)
                    .isThrownBy(DatabaseDescriptor::initializeBackgroundWriteDiskAccessMode)
                    .withMessageContaining("background_write_disk_access_mode");
            }
        }
        finally
        {
            conf.background_write_disk_access_mode = savedMode;
        }
    }

    @Test
    public void testGetDirectIOWritePaths() throws IOException
    {
        Config conf = DatabaseDescriptor.getRawConfig();
        Config.DiskAccessMode savedCommitLogMode = DatabaseDescriptor.getCommitLogWriteDiskAccessMode();
        Config.DiskAccessMode savedBgWriteMode = DatabaseDescriptor.getBackgroundWriteDiskAccessMode();
        String savedCommitLogLocation = DatabaseDescriptor.getCommitLogLocation();
        String[] savedDataDirs = conf.data_file_directories;
        String savedLocalSystemDir = conf.local_system_data_file_directory;
        try
        {
            Path baseDir = Files.createTempDirectory("testGetDirectIOWritePaths");
            String dataDir1 = baseDir.resolve("dio-data-1").toString();
            String dataDir2 = baseDir.resolve("dio-data-2").toString();
            String commitLogDir = baseDir.resolve("dio-commitlog").toString();

            conf.local_system_data_file_directory = null;
            conf.data_file_directories = new String[]{ dataDir1, dataDir2 };
            DatabaseDescriptor.setCommitLogLocation(commitLogDir);

            Path commitLogPath = new File(commitLogDir).toPath();
            Set<Path> dataPaths = new HashSet<>();
            for (String dir : DatabaseDescriptor.getAllDataFileLocations())
                dataPaths.add(new File(dir).toPath());

            // Neither write path uses Direct I/O.
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(Config.DiskAccessMode.standard);
            DatabaseDescriptor.setBackgroundWriteDiskAccessMode(Config.DiskAccessMode.standard);
            assertThat(DatabaseDescriptor.getDirectIOWritePaths()).isEmpty();

            // Only the commit log uses Direct I/O.
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(Config.DiskAccessMode.direct);
            DatabaseDescriptor.setBackgroundWriteDiskAccessMode(Config.DiskAccessMode.standard);
            assertThat(DatabaseDescriptor.getDirectIOWritePaths()).containsExactly(commitLogPath);

            // Only background SSTable writes use Direct I/O, which must enumerate every data directory.
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(Config.DiskAccessMode.standard);
            DatabaseDescriptor.setBackgroundWriteDiskAccessMode(Config.DiskAccessMode.direct);
            assertThat(DatabaseDescriptor.getDirectIOWritePaths()).containsExactlyInAnyOrderElementsOf(dataPaths);

            // Both write paths use Direct I/O: the union of the commit log and data directories.
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(Config.DiskAccessMode.direct);
            DatabaseDescriptor.setBackgroundWriteDiskAccessMode(Config.DiskAccessMode.direct);
            Set<Path> expectedUnion = new HashSet<>(dataPaths);
            expectedUnion.add(commitLogPath);
            assertThat(DatabaseDescriptor.getDirectIOWritePaths()).containsExactlyInAnyOrderElementsOf(expectedUnion);
        }
        finally
        {
            DatabaseDescriptor.setCommitLogWriteDiskAccessMode(savedCommitLogMode);
            DatabaseDescriptor.setBackgroundWriteDiskAccessMode(savedBgWriteMode);
            DatabaseDescriptor.setCommitLogLocation(savedCommitLogLocation);
            conf.data_file_directories = savedDataDirs;
            conf.local_system_data_file_directory = savedLocalSystemDir;
        }
    }

    @Test
    public void testSetCompressedReadAheadBufferSizeInKb()
    {
        int original = DatabaseDescriptor.getCompressedReadAheadBufferSizeInKB();
        try
        {
            // 0 should be a legal value, and represents disabling read-ahead buffer
            DatabaseDescriptor.setCompressedReadAheadBufferSizeInKb(0);
            assertEquals(0, DatabaseDescriptor.getCompressedReadAheadBufferSizeInKB());
            assertEquals(0, DatabaseDescriptor.getCompressedReadAheadBufferSize());

            Assertions.assertThatThrownBy(() -> DatabaseDescriptor.setCompressedReadAheadBufferSizeInKb(255))
                      .isInstanceOf(IllegalArgumentException.class)
                      .hasMessage("compressed_read_ahead_buffer_size_in_kb must be at least 256KiB (set to 0 to disable)");

            DatabaseDescriptor.setCompressedReadAheadBufferSizeInKb(256);
            assertEquals(256, DatabaseDescriptor.getCompressedReadAheadBufferSizeInKB());

            DTEST_IS_IN_JVM_DTEST.setBoolean(true);
            try
            {
                Assertions.assertThatThrownBy(() -> DatabaseDescriptor.setCompressedReadAheadBufferSizeInKb(63))
                          .isInstanceOf(IllegalArgumentException.class)
                          .hasMessage("compressed_read_ahead_buffer_size_in_kb must be at least 64KiB (set to 0 to disable)");

                DatabaseDescriptor.setCompressedReadAheadBufferSizeInKb(64);
                assertEquals(64, DatabaseDescriptor.getCompressedReadAheadBufferSizeInKB());
            }
            finally
            {
                DTEST_IS_IN_JVM_DTEST.reset();
            }
        }
        finally
        {
            DatabaseDescriptor.setCompressedReadAheadBufferSizeInKb(original);
        }
    }

    @Test
    public void testCmsReconfigurationWaitTimeoutRejectsZeroAtStartup()
    {
        Config config = DatabaseDescriptor.loadConfig();
        config.cms_reconfiguration_wait_timeout = new DurationSpec.LongMillisecondsBound("0ms");
        try
        {
            assertThatThrownBy(() -> DatabaseDescriptor.unsafeDaemonInitialization(() -> config))
                .isInstanceOf(ConfigurationException.class)
                .hasMessageContaining("cms_reconfiguration_wait_timeout must be positive");
        }
        finally
        {
            // restore a valid config for the remaining tests in this class
            DatabaseDescriptor.unsafeDaemonInitialization(DatabaseDescriptor::loadConfig);
        }
    }

    @Test
    public void testCmsReconfigurationWaitTimeoutSetterRejectsZero()
    {
        assertThatThrownBy(() -> DatabaseDescriptor.setCmsReconfigurationWaitTimeout(0))
            .isInstanceOf(IllegalArgumentException.class)
            .hasMessageContaining("cms_reconfiguration_wait_timeout must be positive");
    }
}
