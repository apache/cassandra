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

package org.apache.cassandra.audit;

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import com.google.common.collect.ImmutableMap;
import com.google.common.net.InetAddresses;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.auth.AuthenticatedUser;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.diag.DiagnosticEventService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;

import static org.apache.cassandra.auth.MutualTlsAuthenticator.METADATA_IDENTITY_KEY;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Unit tests for {@link AuditLogEntry}
 */
public class AuditLogEntryTest
{
    AuditLogEntry entry;

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void setup()
    {
        InetSocketAddress remoteAddress = new InetSocketAddress("127.0.0.1", 9999);

        ImmutableMap<String, Object> userMetadata = ImmutableMap.of(METADATA_IDENTITY_KEY, "cassandra_user_identity");
        AuthenticatedUser mockAuthenticatedUser = mock(AuthenticatedUser.class);
        when(mockAuthenticatedUser.getName()).thenReturn("cassandra_user");
        when(mockAuthenticatedUser.getMetadata()).thenReturn(userMetadata);

        ClientState mockClientState = mock(ClientState.class);
        when(mockClientState.getRemoteAddress()).thenReturn(remoteAddress);
        when(mockClientState.getUser()).thenReturn(mockAuthenticatedUser);
        when(mockClientState.getKeyspace()).thenReturn("test_keyspace");

        QueryState mockQueryState = mock(QueryState.class);
        when(mockQueryState.getClientState()).thenReturn(mockClientState);

        entry = new AuditLogEntry.Builder(mockQueryState)
                .setOperation("LOGIN SUCCESSFUL")
                .setType(AuditLogEntryType.LOGIN_SUCCESS)
                .build();
    }

    @Test
    public void testDefaultGetLogString()
    {
        assertThat(entry.getLogString()).matches("user:cassandra_user\\|host:/127.0.0.1:7012\\|" +
                                                 "source:/127.0.0.1\\|port:9999\\|timestamp:\\d+\\|" +
                                                 "type:LOGIN_SUCCESS\\|category:AUTH\\|" +
                                                 "operation:LOGIN SUCCESSFUL\\|identity:cassandra_user_identity");
    }

    @Test
    public void testGetLogStringWithCustomSeparators()
    {
        assertThat(entry.getLogString("=", " ")).matches("user=cassandra_user host=/127.0.0.1:7012 " +
                                                         "source=/127.0.0.1 port=9999 timestamp=\\d+ " +
                                                         "type=LOGIN_SUCCESS category=AUTH " +
                                                         "operation=LOGIN SUCCESSFUL identity=cassandra_user_identity");
    }

    @Test
    public void testProxiedEntryRecordsAuthenticatedUserAndTarget()
    {
        AuthenticatedUser proxy = mock(AuthenticatedUser.class);
        when(proxy.getName()).thenReturn("proxy_svc");
        when(proxy.getMetadata()).thenReturn(ImmutableMap.of(METADATA_IDENTITY_KEY, "proxy_identity"));
        AuthenticatedUser target = mock(AuthenticatedUser.class);
        when(target.getName()).thenReturn("alice");

        ClientState clientState = mock(ClientState.class);
        when(clientState.isProxied()).thenReturn(true);
        when(clientState.getProxiedBy()).thenReturn(proxy);
        when(clientState.getUser()).thenReturn(target);
        when(clientState.getCidrAddress()).thenReturn(new InetSocketAddress(InetAddresses.forString("10.20.30.5"), 0));
        QueryState queryState = mock(QueryState.class);
        when(queryState.getClientState()).thenReturn(clientState);

        AuditLogEntry proxied = new AuditLogEntry.Builder(queryState).setType(AuditLogEntryType.SELECT).build();

        assertThat(proxied.getUser()).isEqualTo("proxy_svc");
        assertThat(proxied.getExecutedAs()).isEqualTo("alice");
        assertThat(proxied.getClientAddress()).isEqualTo(InetAddresses.forString("10.20.30.5"));
        assertThat(proxied.getLogString()).startsWith("user:proxy_svc|executed_as:alice|host:");
        assertThat(proxied.getLogString()).contains("|client_ip:10.20.30.5|");
        assertThat(proxied.getLogString()).contains(METADATA_IDENTITY_KEY + ":proxy_identity");
        AuditLogEntry copied = new AuditLogEntry.Builder(proxied).build();
        assertThat(copied.getExecutedAs()).isEqualTo("alice");
        assertThat(copied.getClientAddress()).isEqualTo(InetAddresses.forString("10.20.30.5"));
    }

    @Test
    public void testNonProxiedEntryHasNoExecutedAs()
    {
        assertThat(entry.getExecutedAs()).isNull();
        assertThat(entry.getClientAddress()).isNull();
        assertThat(entry.getLogString()).doesNotContain("executed_as");
        assertThat(entry.getLogString()).doesNotContain("client_ip");
    }

    @Test
    public void testAuditEventToMapIncludesExecutedAsOnlyWhenProxied()
    {
        boolean prev = DatabaseDescriptor.diagnosticEventsEnabled();
        DatabaseDescriptor.setDiagnosticEventsEnabled(true);
        List<AuditEvent> events = new ArrayList<>();
        Consumer<AuditEvent> listener = events::add;
        DiagnosticEventService.instance().subscribe(AuditEvent.class, listener);
        try
        {
            InetAddress clientIp = InetAddresses.forString("10.20.30.5");
            AuditEvent.create(new AuditLogEntry.Builder(AuditLogEntryType.SELECT)
                              .setUser("proxy_svc")
                              .setExecutedAs("alice")
                              .setClientAddress(clientIp)
                              .build());
            AuditEvent.create(new AuditLogEntry.Builder(AuditLogEntryType.SELECT)
                              .setUser("alice")
                              .build());

            assertThat(events).hasSize(2);
            assertThat(events.get(0).toMap()).containsEntry("user", "proxy_svc")
                                             .containsEntry("executed_as", "alice")
                                             .containsEntry("client_ip", "10.20.30.5");
            assertThat(events.get(1).toMap()).containsEntry("user", "alice")
                                             .doesNotContainKey("executed_as")
                                             .doesNotContainKey("client_ip");
        }
        finally
        {
            DiagnosticEventService.instance().unsubscribe(AuditEvent.class, listener);
            DatabaseDescriptor.setDiagnosticEventsEnabled(prev);
        }
    }

    @Test
    public void testGetLogStringEscapesSeparatorsAndControlChars()
    {
        AuditLogEntry forged = new AuditLogEntry.Builder(AuditLogEntryType.UNAUTHORIZED_ATTEMPT)
                               .setUser("proxy_svc")
                               .setExecutedAs("alice|type:LOGIN_SUCCESS\nuser:cassandra")
                               .build();

        String log = forged.getLogString();
        assertThat(log).startsWith("user:proxy_svc|executed_as:alice\\|type\\:LOGIN_SUCCESS\\nuser\\:cassandra|host:");
        assertThat(log).doesNotContain("\n");
    }
}
