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

package org.apache.cassandra.transport;

import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import org.awaitility.Awaitility;
import org.junit.Assume;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.virtual.AbstractVirtualTable;
import org.apache.cassandra.db.virtual.SimpleDataSet;
import org.apache.cassandra.db.virtual.VirtualKeyspace;
import org.apache.cassandra.db.virtual.VirtualKeyspaceRegistry;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;

import io.netty.buffer.PoolArenaMetric;
import io.netty.buffer.PooledByteBufAllocator;
import io.netty.buffer.PooledByteBufAllocatorMetric;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

@RunWith(Parameterized.class)
public class ResponseEncodingFailureTest extends NativeProtocolLimitsTestBase
{
    private static final String WARNING_KEYSPACE = "long_warning_ks";
    private static final String LONG_STRING = Strings.repeat("a", 40000);
    // 4 UTF-8 bytes per character, so fewer than Short.MAX_VALUE chars but more bytes
    private static final String EMOJI = "\uD83D\uDE00";
    private static final String LONG_WARNING = Strings.repeat(EMOJI, 10000);

    @Parameterized.Parameters(name = "{0}")
    public static Collection<Object[]> versions()
    {
        return ProtocolVersion.SUPPORTED.stream()
                                        .filter(v -> v.isGreaterOrEqualTo(ProtocolVersion.V4))
                                        .map(v -> new Object[]{ v })
                                        .collect(Collectors.toList());
    }

    public ResponseEncodingFailureTest(ProtocolVersion version)
    {
        super(version);
    }

    @BeforeClass
    public static void setUp()
    {
        // requests then hold bytes from the endpoint and global in-flight limits
        DatabaseDescriptor.setNativeTransportReceiveQueueCapacityInBytes(1);

        TableMetadata metadata = TableMetadata.builder(WARNING_KEYSPACE, "long_warning")
                                              .kind(TableMetadata.Kind.VIRTUAL)
                                              .addPartitionKeyColumn("pk", Int32Type.instance)
                                              .build();
        VirtualKeyspaceRegistry.instance.register(new VirtualKeyspace(WARNING_KEYSPACE, ImmutableList.of(new AbstractVirtualTable.SimpleTable(metadata, () -> {
            ClientWarn.instance.warn(LONG_WARNING);
            return new SimpleDataSet(metadata);
        }))));

        requireNetwork();
    }

    @Test
    public void testErrorMessageOverMaxStringLength()
    {
        try (SimpleClient client = client())
        {
            QueryMessage query = new QueryMessage("SELECT * FROM system.local " + LONG_STRING, queryOptions());
            Message.Response response = client.execute(query, false);

            assertThat(response).isInstanceOf(ErrorMessage.class);
            ErrorMessage error = (ErrorMessage) response;
            assertThat(error.error).isInstanceOf(SyntaxException.class);
            assertEquals(Short.MAX_VALUE, CBUtil.encodedUTF8Length(error.error.getMessage()));
            assertNoBytesInFlight();
        }
    }

    @Test
    public void testWarningOverMaxStringLength()
    {
        try (SimpleClient client = client())
        {
            QueryMessage query = new QueryMessage("SELECT * FROM " + WARNING_KEYSPACE + ".long_warning", queryOptions());
            Message.Response response = client.execute(query, false);

            assertThat(response).isInstanceOf(ResultMessage.Rows.class);
            assertThat(response.getWarnings()).hasSize(1);
            assertEquals(Strings.repeat(EMOJI, (Short.MAX_VALUE - " [truncated]".length()) / 4) + " [truncated]",
                         response.getWarnings().get(0));
            assertNoBytesInFlight();
        }
    }

    @Test
    public void testUnencodableResponse()
    {
        try (SimpleClient client = client())
        {
            QueryMessage query = new QueryMessage("SELECT key AS \"" + LONG_STRING + "\" FROM system.local", queryOptions());
            Message.Response response = client.execute(query, false);

            assertThat(response).isInstanceOf(ErrorMessage.class);
            assertEquals(ExceptionCode.SERVER_ERROR, ((ErrorMessage) response).error.code());
            assertNoBytesInFlight();

            assertThat(client.execute(new QueryMessage("SELECT key FROM system.local", queryOptions()), false)).isInstanceOf(ResultMessage.Rows.class);
        }
    }

    @Test
    public void testUnencodableCustomPayloadReleasesBody()
    {
        Assume.assumeTrue(CBUtil.allocator instanceof PooledByteBufAllocator);
        PooledByteBufAllocatorMetric metric = ((PooledByteBufAllocator) CBUtil.allocator).metric();
        // a body over the chunk size is a huge allocation, freed as soon as it is released
        Message.Response response = new ResultMessage.Void();
        response.setCustomPayload(ImmutableMap.of(LONG_STRING, ByteBuffer.allocate(metric.chunkSize())));
        long before = activeHugeAllocations(metric);

        assertThatThrownBy(() -> response.encode(version, 1)).hasRootCauseInstanceOf(IllegalArgumentException.class);
        assertEquals(before, activeHugeAllocations(metric));
    }

    private static long activeHugeAllocations(PooledByteBufAllocatorMetric metric)
    {
        return Stream.concat(metric.directArenas().stream(), metric.heapArenas().stream())
                     .mapToLong(PoolArenaMetric::numActiveHugeAllocations)
                     .sum();
    }

    private static void assertNoBytesInFlight()
    {
        ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(FBUtilities.getJustLocalAddress());
        try
        {
            Awaitility.await()
                      .atMost(10, TimeUnit.SECONDS)
                      .untilAsserted(() -> {
                          assertEquals(0, allocator.endpointUsing());
                          assertEquals(0, allocator.globallyUsing());
                      });
        }
        finally
        {
            allocator.release();
        }
    }
}
