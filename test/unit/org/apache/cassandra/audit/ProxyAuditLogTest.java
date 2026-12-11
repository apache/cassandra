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

import java.io.IOException;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.stream.Collectors;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import com.google.common.net.InetAddresses;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Audit log entries produced by proxy execution (CEP-64).
 */
public class ProxyAuditLogTest extends CQLTester
{
    private static final String PROXY_ROLE = "proxy_svc";
    private static final String PASSWORD = "secret";

    private String table;

    @BeforeClass
    public static void setupAuthAndAudit() throws IOException
    {
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);

        AuditLogOptions options = new AuditLogOptions();
        options.audit_logs_dir = Files.createTempDirectory("ProxyAuditLogTest").toString();
        options.enabled = true;
        options.logger = new ParameterizedClass("InMemoryAuditLogger", null);
        DatabaseDescriptor.setAuditLoggingOptions(options);

        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void setupRolesDataAndAuditLog()
    {
        AuditLogManager.instance.enable(DatabaseDescriptor.getAuditLoggingOptions());

        useSuperUser();
        for (String role : new String[]{ PROXY_ROLE, "alice", "carol" })
            executeNet(format("DROP ROLE IF EXISTS %s", role));

        executeNet(format("CREATE ROLE %s WITH LOGIN = true AND PASSWORD = '%s'", PROXY_ROLE, PASSWORD));
        executeNet(format("CREATE ROLE alice WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        executeNet(format("CREATE ROLE carol WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));

        table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        executeNet(format("GRANT SELECT ON TABLE %s TO alice", table));
        executeNet(format("GRANT PROXY ON ROLE alice TO %s", PROXY_ROLE));

        auditLog().clear();
    }

    @After
    public void disableAuditLog()
    {
        StorageService.instance.disableAuditLog();
    }

    @Test
    public void testProxiedRequestRecordsBothIdentities()
    {
        asProxy(new SimpleStatement(select()), "alice");

        AuditLogEntry entry = single(select());
        assertThat(entry.getType()).isEqualTo(AuditLogEntryType.SELECT);
        assertThat(entry.getUser()).isEqualTo(PROXY_ROLE);
        assertThat(entry.getExecutedAs()).isEqualTo("alice");
    }

    @Test
    public void testOrdinaryRequestHasNoExecutedAs()
    {
        assertThatThrownBy(() -> asProxy(new SimpleStatement(select()), null)).isInstanceOf(UnauthorizedException.class);

        AuditLogEntry entry = single(select());
        assertThat(entry.getUser()).isEqualTo(PROXY_ROLE);
        assertThat(entry.getExecutedAs()).isNull();
    }

    @Test
    public void testFailureAsTargetRecordsTarget()
    {
        String insert = format("INSERT INTO %s (k, v) VALUES (2, 'x')", table);
        assertThatThrownBy(() -> asProxy(new SimpleStatement(insert), "alice")).isInstanceOf(UnauthorizedException.class);

        AuditLogEntry entry = single(insert);
        assertThat(entry.getType()).isEqualTo(AuditLogEntryType.UNAUTHORIZED_ATTEMPT);
        assertThat(entry.getUser()).isEqualTo(PROXY_ROLE);
        assertThat(entry.getExecutedAs()).isEqualTo("alice");
    }

    @Test
    public void testRefusedProxyAttemptRecordsAttemptedTarget()
    {
        assertThatThrownBy(() -> asProxy(new SimpleStatement(select()), "carol")).isInstanceOf(UnauthorizedException.class);

        AuditLogEntry entry = single(select());
        assertThat(entry.getType()).isEqualTo(AuditLogEntryType.UNAUTHORIZED_ATTEMPT);
        assertThat(entry.getUser()).isEqualTo(PROXY_ROLE);
        assertThat(entry.getExecutedAs()).isEqualTo("carol");
        assertThat(entry.getOperation()).contains("not authorized to proxy as 'carol'");
    }

    @Test
    public void testPreparedExecuteRecordsBothIdentities()
    {
        useUser(PROXY_ROLE, PASSWORD);
        Statement bound = sessionNet().prepare(select()).bind();
        auditLog().clear(); // drop the entry for the PREPARE itself

        asProxy(bound, "alice");

        AuditLogEntry entry = single(select());
        assertThat(entry.getUser()).isEqualTo(PROXY_ROLE);
        assertThat(entry.getExecutedAs()).isEqualTo("alice");
        assertThat(entry.getClientAddress()).isEqualTo(InetAddresses.forString("127.0.0.1"));
        assertThat(entry.getLogString()).contains("|client_ip:127.0.0.1|");
    }

    @Test
    public void testInvalidClientIpRecordsExecutedAs()
    {
        useUser(PROXY_ROLE, PASSWORD);
        SimpleStatement missingIp = new SimpleStatement(select());
        missingIp.setOutgoingPayload(Collections.singletonMap("ProxyExecute", ByteBufferUtil.bytes("alice")));
        assertThatThrownBy(() -> sessionNet().execute(missingIp)).isInstanceOf(InvalidQueryException.class);

        AuditLogEntry entry = single(select());
        assertThat(entry.getType()).isEqualTo(AuditLogEntryType.REQUEST_FAILURE);
        assertThat(entry.getUser()).isEqualTo(PROXY_ROLE);
        assertThat(entry.getExecutedAs()).isEqualTo("alice");
        assertThat(entry.getClientAddress()).isNull();
    }

    @Test
    public void testBatchRecordsBothIdentities()
    {
        asSuperuser(format("GRANT MODIFY ON TABLE %s TO alice", table));
        BatchStatement batch = new BatchStatement();
        batch.add(new SimpleStatement(format("INSERT INTO %s (k, v) VALUES (3, 'b')", table)));
        auditLog().clear();

        asProxy(batch, "alice");

        // one BATCH entry plus one per statement, all tagged with the batch id
        List<AuditLogEntry> batchEntries = auditLog().stream()
                                                     .filter(e -> e.getBatch() != null)
                                                     .collect(Collectors.toList());
        assertThat(batchEntries).hasSize(2);
        assertThat(batchEntries).allSatisfy(e -> {
            assertThat(e.getUser()).isEqualTo(PROXY_ROLE);
            assertThat(e.getExecutedAs()).isEqualTo("alice");
        });
    }

    private String select()
    {
        return "SELECT * FROM " + table;
    }

    private void asSuperuser(String query)
    {
        useSuperUser();
        executeNet(query);
    }

    /**
     * Sends the statement as proxy_svc, with a ProxyExecute payload set to the target if it's not null.
     */
    private void asProxy(Statement statement, String target)
    {
        useUser(PROXY_ROLE, PASSWORD);
        if (target != null)
            statement.setOutgoingPayload(Map.of("ProxyExecute", ByteBufferUtil.bytes(target),
                                                "ProxyClientIP", ByteBufferUtil.bytes("127.0.0.1")));
        sessionNet().execute(statement);
    }

    private static Queue<AuditLogEntry> auditLog()
    {
        return ((InMemoryAuditLogger) AuditLogManager.instance.getLogger()).inMemQueue;
    }

    /**
     * The only audit entry whose operation contains the given text; other entries (e.g. logins) are ignored.
     */
    private static AuditLogEntry single(String operation)
    {
        List<AuditLogEntry> matching = auditLog().stream()
                                                 .filter(e -> e.getOperation() != null && e.getOperation().contains(operation))
                                                 .collect(Collectors.toList());
        assertThat(matching).hasSize(1);
        return matching.get(0);
    }
}
