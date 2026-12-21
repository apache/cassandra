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

package org.apache.cassandra.auth;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import com.datastax.driver.core.EndPoint;
import com.datastax.driver.core.PlainTextAuthProvider;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.Statement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import com.google.common.collect.Sets;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CIDR;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.statements.BatchStatement;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.AuthResponse;
import org.apache.cassandra.transport.messages.BatchMessage;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.ExecuteMessage;
import org.apache.cassandra.transport.messages.PrepareMessage;
import org.apache.cassandra.transport.messages.QueryMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

public class ProxyExecutionTest extends CQLTester
{
    private static final String PROXY_ROLE = "proxy_svc";
    private static final String PASSWORD = "secret";

    private String table;

    @BeforeClass
    public static void setupAuth()
    {
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void setupRolesAndData()
    {
        useSuperUser();
        for (String role : new String[]{ PROXY_ROLE, "alice", "carol" })
            executeNet(format("DROP ROLE IF EXISTS %s", role));

        executeNet(format("CREATE ROLE %s WITH LOGIN = true AND PASSWORD = '%s'", PROXY_ROLE, PASSWORD));
        executeNet(format("CREATE ROLE alice WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        executeNet(format("CREATE ROLE carol WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));

        table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (1, 'hello')");

        executeNet(format("GRANT SELECT ON TABLE %s TO alice", table));
        executeNet(format("GRANT PROXY ON ROLE alice TO %s", PROXY_ROLE));
    }

    @Test
    public void testMalformedPayload()
    {
        assertThatThrownBy(() -> asProxy(new SimpleStatement(select()),
                                         ByteBufferUtil.EMPTY_BYTE_BUFFER))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("ProxyExecute payload value must not be empty");

        ByteBuffer invalidUtf8 = ByteBuffer.wrap(new byte[]{ (byte) 0xff, (byte) 0xfe });
        assertThatThrownBy(() -> asProxy(new SimpleStatement(select()), invalidUtf8))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("ProxyExecute payload value is not valid UTF-8");

        useUser(PROXY_ROLE, PASSWORD);
        SimpleStatement missingIp = new SimpleStatement(select());
        missingIp.setOutgoingPayload(Collections.singletonMap("ProxyExecute", ByteBufferUtil.bytes("alice")));
        assertThatThrownBy(() -> sessionNet().execute(missingIp))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("ProxyClientIP payload is required for proxy execution");

        SimpleStatement emptyIp = new SimpleStatement(select());
        emptyIp.setOutgoingPayload(Map.of("ProxyExecute", ByteBufferUtil.bytes("alice"),
                                          "ProxyClientIP", ByteBufferUtil.EMPTY_BYTE_BUFFER));
        assertThatThrownBy(() -> sessionNet().execute(emptyIp))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("ProxyClientIP payload value must not be empty");

        SimpleStatement invalidIp = new SimpleStatement(select());
        invalidIp.setOutgoingPayload(Map.of("ProxyExecute", ByteBufferUtil.bytes("alice"),
                                            "ProxyClientIP", ByteBufferUtil.bytes("not-an-ip")));
        assertThatThrownBy(() -> sessionNet().execute(invalidIp))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("ProxyClientIP payload value is not a valid IP address");

        String oversized = "a".repeat(257);
        assertThatThrownBy(() -> asProxy(select(), oversized))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("ProxyExecute payload value exceeds maximum length");

        assertThatThrownBy(() -> asProxy(select(), "alice\nuser:cassandra"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("ProxyExecute payload value must not contain control characters");
    }

    @Test
    public void testTargetCidrRestrictionUsesClientIp()
    {
        AuthTestUtils.insertCidrsMappings(Map.of("vpc_a", Collections.singletonList(CIDR.getInstance("10.20.30.0/24"))));
        asSuperuser("ALTER ROLE alice WITH ACCESS FROM CIDRS { 'vpc_a' }");
        try
        {
            // Allowed end-user IP succeeds even though proxy's own TCP peer is 127.0.0.1
            useUser(PROXY_ROLE, PASSWORD);
            SimpleStatement allowed = new SimpleStatement(select());
            allowed.setOutgoingPayload(Map.of("ProxyExecute", ByteBufferUtil.bytes("alice"),
                                              "ProxyClientIP", ByteBufferUtil.bytes("10.20.30.5")));
            assertRowsNet(sessionNet().execute(allowed), row(1, "hello"));

            // Disallowed end-user IP is rejected against alice's CIDR group
            SimpleStatement denied = new SimpleStatement(select());
            denied.setOutgoingPayload(Map.of("ProxyExecute", ByteBufferUtil.bytes("alice"),
                                             "ProxyClientIP", ByteBufferUtil.bytes("192.168.1.10")));
            assertThatThrownBy(() -> sessionNet().execute(denied))
            .isInstanceOf(UnauthorizedException.class)
            .hasMessageContaining("You do not have access from this IP 192.168.1.10");
        }
        finally
        {
            asSuperuser("ALTER ROLE alice WITH ACCESS FROM ALL CIDRS");
        }
    }

    @Test
    public void testUseIsRejected()
    {
        assertThatThrownBy(() -> asProxy(format("USE %s", KEYSPACE), "alice"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("USE is not supported with proxy execution");

        // USE on the proxy's own session must not leak into proxied requests
        asProxy(format("USE %s", KEYSPACE), null);
        String unqualified = "SELECT * FROM " + currentTable();
        assertThatThrownBy(() -> asProxy(unqualified, null))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("User proxy_svc has no SELECT permission");

        assertThatThrownBy(() -> asProxy(unqualified, "alice"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("No keyspace has been specified");
        assertRowsNet(asProxy(select(), "alice"), row(1, "hello"));
    }

    @Test
    public void testPreparedStatementRunsAsTarget()
    {
        useUser(PROXY_ROLE, PASSWORD);
        Statement bound = sessionNet().prepare(select()).bind();

        assertRowsNet(asProxy(bound, ByteBufferUtil.bytes("alice")), row(1, "hello"));

        useUser(PROXY_ROLE, PASSWORD);
        Statement insert = sessionNet().prepare(format("INSERT INTO %s (k, v) VALUES (5, 'x')", table)).bind();
        assertThatThrownBy(() -> asProxy(insert, ByteBufferUtil.bytes("alice"))).isInstanceOf(UnauthorizedException.class)
                                                                                .hasMessageContaining("User alice has no MODIFY permission");

        // PREPARE itself is proxied too: the proxy checks run when preparing
        SimpleStatement asCarol = new SimpleStatement(select());
        asCarol.setOutgoingPayload(Map.of("ProxyExecute", ByteBufferUtil.bytes("carol"),
                                          "ProxyClientIP", ByteBufferUtil.bytes("127.0.0.1")));
        assertThatThrownBy(() -> sessionNet().prepare(asCarol)).isInstanceOf(UnauthorizedException.class)
                                                               .hasMessageContaining("Role 'proxy_svc' is not authorized to proxy as 'carol'");
    }

    @Test
    public void testEveryRequestTypeIsClassified()
    {
        // call ProxyExecution.resolve at the start of execute(): QueryMessage, ExecuteMessage, BatchMessage, PrepareMessage
        Set<Message.Type> proxied = EnumSet.of(Message.Type.QUERY, Message.Type.EXECUTE, Message.Type.BATCH, Message.Type.PREPARE);
        // ignore the payload: connection setup, login and event registration run no statement
        Set<Message.Type> ignored = EnumSet.of(Message.Type.STARTUP, Message.Type.CREDENTIALS, Message.Type.OPTIONS,
                                               Message.Type.REGISTER, Message.Type.AUTH_RESPONSE);

        Set<Message.Type> requestTypes = Arrays.stream(Message.Type.values())
                                               .filter(t -> t.direction == Message.Direction.REQUEST)
                                               .collect(Collectors.toSet());

        assertEquals("A request type was added or removed. Decide whether it must call ProxyExecution.resolve, " +
                     "then add it to 'proxied' (and call resolve in its execute()) or 'ignored'.",
                     requestTypes, Sets.union(proxied, ignored));
    }

    @Test
    public void testProxiedRejectsKeyspaceOptionAndUnqualifiedPrepared() throws Exception
    {
        asSuperuser(format("GRANT MODIFY ON TABLE %s TO alice", table));
        String tblName = table.substring(KEYSPACE.length() + 1);
        Map<String, ByteBuffer> proxyPayload = Map.of("ProxyExecute", ByteBufferUtil.bytes("alice"),
                                                      "ProxyClientIP", ByteBufferUtil.bytes("127.0.0.1"));
        QueryOptions optionsWithKeyspace = QueryOptions.create(QueryOptions.DEFAULT.getConsistency(),
                                                               QueryOptions.DEFAULT.getValues(),
                                                               QueryOptions.DEFAULT.skipMetadata(),
                                                               QueryOptions.DEFAULT.getPageSize(),
                                                               QueryOptions.DEFAULT.getPagingState(),
                                                               QueryOptions.DEFAULT.getSerialConsistency(),
                                                               ProtocolVersion.V5,
                                                               KEYSPACE);

        try (SimpleClient client = newSimpleClient(ProtocolVersion.V5))
        {
            byte[] authToken = new PlainTextAuthProvider(PROXY_ROLE, PASSWORD).newAuthenticator((EndPoint) null, null).initialResponse();
            client.execute(new AuthResponse(authToken));

            // Prepare unqualified statements without ProxyExecute using Protocol v5 PrepareMessage.keyspace
            ResultMessage.Prepared unqualifiedSelect = (ResultMessage.Prepared) client.execute(new PrepareMessage("SELECT * FROM " + tblName, KEYSPACE));
            ResultMessage.Prepared unqualifiedInsert = (ResultMessage.Prepared) client.execute(new PrepareMessage(format("INSERT INTO %s (k, v) VALUES (2, 'b')", tblName), KEYSPACE));
            ResultMessage.Prepared qualifiedSelect = (ResultMessage.Prepared) client.execute(new PrepareMessage(select(), null));
            ResultMessage.Prepared listRoles = (ResultMessage.Prepared) client.execute(new PrepareMessage("LIST ROLES OF alice", null));

            // Protocol v5 per-request keyspace option must be rejected on PREPARE, QUERY, EXECUTE, and BATCH
            assertProxiedInvalidRequest(client, new PrepareMessage("SELECT * FROM " + tblName, KEYSPACE), proxyPayload,
                                        "Keyspace option is not supported with proxy execution");
            assertProxiedInvalidRequest(client, new QueryMessage("SELECT * FROM " + tblName, optionsWithKeyspace), proxyPayload,
                                        "Keyspace option is not supported with proxy execution");
            assertProxiedInvalidRequest(client, new ExecuteMessage(qualifiedSelect.statementId, qualifiedSelect.resultMetadataId, optionsWithKeyspace), proxyPayload,
                                        "Keyspace option is not supported with proxy execution");
            assertProxiedInvalidRequest(client, new BatchMessage(BatchStatement.Type.UNLOGGED,
                                                                 Collections.singletonList(format("INSERT INTO %s (k, v) VALUES (2, 'b')", table)),
                                                                 Collections.singletonList(ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS),
                                                                 optionsWithKeyspace),
                                        proxyPayload, "Keyspace option is not supported with proxy execution");

            // Unqualified prepared statements must be rejected on EXECUTE and BATCH under ProxyExecute
            assertProxiedInvalidRequest(client, new ExecuteMessage(unqualifiedSelect.statementId, unqualifiedSelect.resultMetadataId, QueryOptions.DEFAULT), proxyPayload,
                                        "Unqualified prepared statements are not supported with proxy execution");
            assertProxiedInvalidRequest(client, new BatchMessage(BatchStatement.Type.UNLOGGED,
                                                                 Collections.singletonList(unqualifiedInsert.statementId),
                                                                 Collections.singletonList(ByteArrayUtil.EMPTY_ARRAY_OF_BYTE_ARRAYS),
                                                                 QueryOptions.DEFAULT),
                                        proxyPayload, "Unqualified prepared statements are not supported with proxy execution");

            // Qualified and non-keyspace prepared statements still succeed under ProxyExecute
            ExecuteMessage validExec = new ExecuteMessage(qualifiedSelect.statementId, qualifiedSelect.resultMetadataId, QueryOptions.DEFAULT);
            validExec.setCustomPayload(proxyPayload);
            assertThat(client.execute(validExec)).isInstanceOf(ResultMessage.Rows.class);

            ExecuteMessage validNonKeyspace = new ExecuteMessage(listRoles.statementId, listRoles.resultMetadataId, QueryOptions.DEFAULT);
            validNonKeyspace.setCustomPayload(proxyPayload);
            assertThat(client.execute(validNonKeyspace)).isInstanceOf(ResultMessage.Rows.class);
        }
    }

    private static void assertProxiedInvalidRequest(SimpleClient client, Message.Request request,
                                                    Map<String, ByteBuffer> payload, String expectedMessage)
    {
        request.setCustomPayload(payload);
        Message.Response response = client.execute(request, false);
        assertThat(response).isInstanceOf(ErrorMessage.class);
        Throwable error = (Throwable) ((ErrorMessage) response).error;
        assertThat(error).isInstanceOf(InvalidRequestException.class)
                         .hasMessageContaining(expectedMessage);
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

    private ResultSet asProxy(String query, String target)
    {
        ByteBuffer bytes = target == null ? null : ByteBufferUtil.bytes(target);
        return asProxy(new SimpleStatement(query), bytes);
    }

    private ResultSet asProxy(Statement statement, ByteBuffer target)
    {
        return asCaller(PROXY_ROLE, statement, target);
    }

    /**
     * Sends the statement as the given role, with a ProxyExecute payload set to the target if it's not null.
     */
    private ResultSet asCaller(String caller, Statement statement, ByteBuffer target)
    {
        useUser(caller, PASSWORD);
        if (target != null)
            statement.setOutgoingPayload(Map.of("ProxyExecute", target,
                                                "ProxyClientIP", ByteBufferUtil.bytes("127.0.0.1")));
        return sessionNet().execute(statement);
    }
}

