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

import com.datastax.driver.core.BatchStatement;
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
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.transport.Message;
import org.apache.cassandra.utils.ByteBufferUtil;

import static java.lang.String.format;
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
        for (String role : new String[]{ PROXY_ROLE, "alice", "bob", "carol", "su", "su2", "proxy2", "gateways" })
            executeNet(format("DROP ROLE IF EXISTS %s", role));

        executeNet(format("CREATE ROLE %s WITH LOGIN = true AND PASSWORD = '%s'", PROXY_ROLE, PASSWORD));
        executeNet(format("CREATE ROLE alice WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        executeNet("CREATE ROLE bob WITH LOGIN = false");
        executeNet(format("CREATE ROLE carol WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        executeNet(format("CREATE ROLE su WITH SUPERUSER = true AND LOGIN = true AND PASSWORD = '%s'", PASSWORD));

        table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO %s (k, v) VALUES (1, 'hello')");

        executeNet(format("GRANT SELECT ON TABLE %s TO alice", table));
        executeNet(format("GRANT PROXY ON ROLE alice TO %s", PROXY_ROLE));
        executeNet(format("GRANT PROXY ON ROLE bob TO %s", PROXY_ROLE));
    }

    @Test
    public void testWithoutPayloadRunsAsProxy()
    {
        assertThatThrownBy(() -> asProxy(select(), null)).isInstanceOf(UnauthorizedException.class)
                                                         .hasMessageContaining("User proxy_svc has no SELECT permission");
    }

    @Test
    public void testRunsAsTarget()
    {
        assertRowsNet(asProxy(select(), "alice"), row(1, "hello"));

        // alice's permissions are used: alice has no MODIFY
        assertThatThrownBy(() -> asProxy(format("INSERT INTO %s (k, v) VALUES (2, 'x')", table), "alice"))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("User alice has no MODIFY permission");

        // and proxy_svc's own permissions never apply: it may read this table, alice may not
        String other = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        asSuperuser(format("GRANT SELECT ON TABLE %s TO %s", other, PROXY_ROLE));
        asProxy("SELECT * FROM " + other, null);
        assertThatThrownBy(() -> asProxy("SELECT * FROM " + other, "alice"))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("User alice has no SELECT permission");
    }

    @Test
    public void testProxyAsSelfIsAnOrdinaryRequest()
    {
        assertThatThrownBy(() -> asProxy(select(), PROXY_ROLE)).isInstanceOf(UnauthorizedException.class)
                                                               .hasMessageContaining("User proxy_svc has no SELECT permission");
    }

    @Test
    public void testRequiresProxyPermission()
    {
        assertThatThrownBy(() -> asProxy(select(), "carol"))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("Role 'proxy_svc' is not authorized to proxy as 'carol'");

        // without PROXY on ALL ROLES, a missing role is indistinguishable from a forbidden one
        assertThatThrownBy(() -> asProxy(select(), "nobody"))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("Role 'proxy_svc' is not authorized to proxy as 'nobody'");
    }

    @Test
    public void testTargetMustBeAbleToLogIn()
    {
        assertThatThrownBy(() -> asProxy(select(), "bob"))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("Role 'bob' is not permitted to log in");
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
        asCarol.setOutgoingPayload(Collections.singletonMap("ProxyExecute", ByteBufferUtil.bytes("carol")));
        assertThatThrownBy(() -> sessionNet().prepare(asCarol)).isInstanceOf(UnauthorizedException.class)
                                                               .hasMessageContaining("Role 'proxy_svc' is not authorized to proxy as 'carol'");
    }

    @Test
    public void testBatchRunsAsTarget()
    {
        BatchStatement batch = new BatchStatement();
        batch.add(new SimpleStatement(format("INSERT INTO %s (k, v) VALUES (3, 'b')", table)));

        assertThatThrownBy(() -> asProxy(batch, ByteBufferUtil.bytes("alice")))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("User alice has no MODIFY permission");

        asSuperuser(format("GRANT MODIFY ON TABLE %s TO alice", table));

        // a batch is denied as a whole if alice may not run any one of its statements
        String other = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        BatchStatement mixed = new BatchStatement();
        mixed.add(new SimpleStatement(format("INSERT INTO %s (k, v) VALUES (4, 'allowed')", table)));
        mixed.add(new SimpleStatement(format("INSERT INTO %s (k, v) VALUES (4, 'denied')", other)));
        assertThatThrownBy(() -> asProxy(mixed, ByteBufferUtil.bytes("alice"))).isInstanceOf(UnauthorizedException.class)
                                                                               .hasMessageContaining("User alice has no MODIFY permission");
        assertRows(execute(format("SELECT v FROM %s WHERE k = 4", table)));

        asProxy(batch, ByteBufferUtil.bytes("alice"));
        assertRows(execute(format("SELECT v FROM %s WHERE k = 3", table)), row("b"));
    }

    @Test
    public void testProxyOnAllRoles()
    {
        asSuperuser(format("GRANT PROXY ON ALL ROLES TO %s", PROXY_ROLE));

        // now runs as carol, who has no SELECT
        assertThatThrownBy(() -> asProxy(select(), "carol")).isInstanceOf(UnauthorizedException.class)
                                                            .hasMessageContaining("User carol has no SELECT permission");

        // only callers with PROXY on ALL ROLES learn that a role doesn't exist
        assertThatThrownBy(() -> asProxy(select(), "nobody")).isInstanceOf(UnauthorizedException.class)
                                                             .hasMessageContaining("Role 'nobody' does not exist");
    }

    @Test
    public void testProxyOnAllRolesExcludesSuperuserTargets()
    {
        asSuperuser(format("GRANT PROXY ON ALL ROLES TO %s", PROXY_ROLE));
        asSuperuser("GRANT su TO carol");

        assertThatThrownBy(() -> asProxy(select(), "su")).isInstanceOf(UnauthorizedException.class);
        assertThatThrownBy(() -> asProxy(select(), "carol")).isInstanceOf(UnauthorizedException.class);

        Guardrails.instance.setProxySuperuserEnabled(true);
        try
        {
            assertThatThrownBy(() -> asProxy(select(), "su")).isInstanceOf(UnauthorizedException.class);
            assertThatThrownBy(() -> asProxy(select(), "carol")).isInstanceOf(UnauthorizedException.class);
        }
        finally
        {
            Guardrails.instance.setProxySuperuserEnabled(false);
        }
    }

    @Test
    public void testProxyExecuteBlockedWhenTargetPromotedToSuperuserUnderDefaultGuardrail()
    {
        asSuperuser(format("GRANT SELECT ON TABLE %s TO carol", table));
        asSuperuser(format("GRANT PROXY ON ROLE carol TO %s", PROXY_ROLE));
        assertRowsNet(asProxy(select(), "carol"), row(1, "hello"));

        asSuperuser("GRANT su TO carol");

        assertThatThrownBy(() -> asProxy(select(), "carol"))
        .isInstanceOf(InvalidQueryException.class)
        .hasMessageContaining("Proxy execution as a superuser is not allowed");
    }

    @Test
    public void testProxyAsSuperuserWithExplicitAndInheritedGrantWhenGuardrailEnabled()
    {
        Guardrails.instance.setProxySuperuserEnabled(true);
        try
        {
            // Direct explicit PROXY grant on superuser target
            asSuperuser(format("GRANT PROXY ON ROLE su TO %s", PROXY_ROLE));
            assertRowsNet(asProxy(select(), "su"), row(1, "hello"));

            // Inherited explicit PROXY grant via a LOGIN = false group role
            asSuperuser(format("CREATE ROLE proxy2 WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
            asSuperuser("CREATE ROLE gateways WITH LOGIN = false");
            asSuperuser("GRANT PROXY ON ROLE su TO gateways");
            asSuperuser("GRANT gateways TO proxy2");
            assertRowsNet(asCaller("proxy2", new SimpleStatement(select()), ByteBufferUtil.bytes("su")), row(1, "hello"));
        }
        finally
        {
            Guardrails.instance.setProxySuperuserEnabled(false);
        }
    }

    @Test
    public void testSuperuserCallerCanProxyAsSuperuserTargetUnderDefaultGuardrail()
    {
        asSuperuser(format("CREATE ROLE su2 WITH SUPERUSER = true AND LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        assertRowsNet(asCaller("su", new SimpleStatement(select()), ByteBufferUtil.bytes("su2")), row(1, "hello"));
    }

    @Test
    public void testTargetMaskingApplies()
    {
        String masked = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, v text MASKED WITH DEFAULT)");
        execute(format("INSERT INTO %s (k, v) VALUES (1, 'secret')", masked));
        asSuperuser(format("GRANT SELECT ON TABLE %s TO alice", masked));
        asSuperuser(format("GRANT SELECT ON TABLE %s TO %s", masked, PROXY_ROLE));
        asSuperuser(format("GRANT UNMASK ON TABLE %s TO %s", masked, PROXY_ROLE));

        // proxy_svc sees clear data itself
        assertRowsNet(asProxy("SELECT v FROM " + masked, null), row("secret"));

        // but as alice, who has no UNMASK, the value is masked
        assertRowsNet(asProxy("SELECT v FROM " + masked, "alice"), row("****"));
    }

    @Test
    public void testWhoMayProxy()
    {
        // a superuser needs no PROXY grant (su has none on alice)
        assertRowsNet(asCaller("su", new SimpleStatement(select()), ByteBufferUtil.bytes("alice")), row(1, "hello"));

        // PROXY is inherited through granted roles
        asSuperuser(format("CREATE ROLE proxy2 WITH LOGIN = true AND PASSWORD = '%s'", PASSWORD));
        asSuperuser("CREATE ROLE gateways");
        asSuperuser("GRANT PROXY ON ROLE alice TO gateways");
        asSuperuser("GRANT gateways TO proxy2");
        assertRowsNet(asCaller("proxy2", new SimpleStatement(select()), ByteBufferUtil.bytes("alice")), row(1, "hello"));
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

