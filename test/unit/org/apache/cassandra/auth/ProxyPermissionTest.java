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

import java.util.Arrays;
import java.util.Collections;
import java.util.EnumSet;
import java.util.stream.Collectors;

import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import com.google.common.collect.Sets;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.guardrails.Guardrails;

import static java.lang.String.format;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class ProxyPermissionTest extends CQLTester
{
    private static final String PROXY = "proxy_svc";
    private static final String TARGET = "target";
    private static final String CREATOR = "creator";
    private static final String CHILD = "child";
    private static final String PASSWORD = "secret";

    @BeforeClass
    public static void setupAuth()
    {
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        requireAuthentication();
        requireNetwork();
    }

    @Before
    public void beforeEachTest()
    {
        useSuperUser();
        for (String role : new String[]{ PROXY, TARGET, CREATOR, CHILD })
            executeNet(format("DROP ROLE IF EXISTS %s", role));

        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", PROXY, PASSWORD));
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", TARGET, PASSWORD));
    }

    @Test
    public void testGrantAndRevokeProxyOnRoles()
    {
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("GRANT PROXY ON ALL ROLES TO %s", PROXY));

        assertRowsNet(executeNet(format("LIST PROXY OF %s", PROXY)),
                      row(PROXY, PROXY, "<all roles>", "PROXY"),
                      row(PROXY, PROXY, "<role target>", "PROXY"));

        executeNet((format("REVOKE PROXY ON ROLE %s FROM %s", TARGET, PROXY)));
        executeNet(format("REVOKE PROXY ON ALL ROLES FROM %s", PROXY));
        assertRowsNet(executeNet(format("LIST PROXY OF %s", PROXY)));
    }

    @Test
    public void testProxyIsOnlyApplicableToRoles()
    {
        assertInvalidMessageNet("does not support any of the requested permissions",
                                format("GRANT PROXY ON ALL KEYSPACES TO %s", PROXY));
        assertInvalidMessageNet("does not support any of the requested permissions",
                                format("GRANT PROXY ON ALL FUNCTIONS TO %s", PROXY));
        assertInvalidMessageNet("does not support any of the requested permissions",
                                format("GRANT PROXY ON ALL MBEANS TO %s", PROXY));

        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        for (String resource : new String[]{ "TABLE " + table,
                                             "ALL TABLES IN KEYSPACE " + KEYSPACE,
                                             "ALL FUNCTIONS IN KEYSPACE " + KEYSPACE,
                                             "MBEAN 'org.apache.cassandra.db:type=Tables'",
                                             "MBEANS 'org.apache.cassandra.db:type=*'" })
        {
            assertInvalidMessageNet("does not support any of the requested permissions",
                                    format("GRANT PROXY ON %s TO %s", resource, PROXY));
            assertInvalidMessageNet("does not support any of the requested permissions",
                                    format("REVOKE PROXY ON %s FROM %s", resource, PROXY));
        }

        executeNet(format("GRANT SELECT, PROXY ON KEYSPACE %s TO %s", KEYSPACE, PROXY));
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)),
                      row(PROXY, PROXY, format("<keyspace %s>", KEYSPACE), "SELECT"));
    }

    @Test
    public void testGrantAllDoesNotIncludeProxy()
    {
        executeNet(format("GRANT ALL PERMISSIONS ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("GRANT ALL PERMISSIONS ON ALL ROLES TO %s", PROXY));
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)),
                      row(PROXY, PROXY, "<all roles>", "CREATE"),
                      row(PROXY, PROXY, "<all roles>", "ALTER"),
                      row(PROXY, PROXY, "<all roles>", "DROP"),
                      row(PROXY, PROXY, "<all roles>", "AUTHORIZE"),
                      row(PROXY, PROXY, "<all roles>", "DESCRIBE"),
                      row(PROXY, PROXY, "<role target>", "ALTER"),
                      row(PROXY, PROXY, "<role target>", "DROP"),
                      row(PROXY, PROXY, "<role target>", "AUTHORIZE"),
                      row(PROXY, PROXY, "<role target>", "DESCRIBE"));
    }

    @Test
    public void testRevokeAllRevokesProxy()
    {
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("GRANT ALL PERMISSIONS ON ROLE %s TO %s", TARGET, PROXY));
        ResultSet res = executeNet(format("REVOKE ALL PERMISSIONS ON ROLE %s FROM %s", TARGET, PROXY));
        assertTrue(res.getExecutionInfo().getWarnings().isEmpty());

        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)));

        // also revokes PROXY granted on ALL ROLES (and emits no warning for ungranted permissions)
        executeNet(format("GRANT PROXY ON ALL ROLES TO %s", PROXY));
        res = executeNet(format("REVOKE ALL PERMISSIONS ON ALL ROLES FROM %s", PROXY));
        assertTrue(res.getExecutionInfo().getWarnings().isEmpty());

        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)));
    }

    @Test
    public void testRevokeAllByNonSuperuserWithoutProxyPreservesProxy()
    {
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", CREATOR, PASSWORD));
        executeNet(format("GRANT CREATE ON ALL ROLES TO %s", CREATOR));

        useUser(CREATOR, PASSWORD);
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", CHILD, PASSWORD));
        executeNet(format("GRANT ALL PERMISSIONS ON ROLE %s TO %s", CHILD, PROXY));

        useSuperUser();
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", CHILD, PROXY));

        // CREATOR has ALTER/DROP/AUTHORIZE/DESCRIBE on CHILD (no PROXY):
        // REVOKE ALL succeeds, revokes the non-PROXY permissions, and preserves superuser-granted PROXY
        useUser(CREATOR, PASSWORD);
        executeNet(format("REVOKE ALL PERMISSIONS ON ROLE %s FROM %s", CHILD, PROXY));

        // explicit REVOKE PROXY still requires PROXY permission
        assertThatThrownBy(() -> executeNet(format("REVOKE PROXY ON ROLE %s FROM %s", CHILD, PROXY)))
        .isInstanceOf(UnauthorizedException.class)
        .hasMessageContaining("has no PROXY permission");

        useSuperUser();
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)),
                      row(PROXY, PROXY, format("<role %s>", CHILD), "PROXY"));
    }

    @Test
    public void testRevokeAllByDelegatedRoleWithProxyRevokesProxy()
    {
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", CREATOR, PASSWORD));
        executeNet(format("GRANT ALL PERMISSIONS ON ROLE %s TO %s", TARGET, CREATOR));
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, CREATOR));
        executeNet(format("GRANT ALL PERMISSIONS ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, PROXY));

        useUser(CREATOR, PASSWORD);
        executeNet(format("REVOKE ALL PERMISSIONS ON ROLE %s FROM %s", TARGET, PROXY));

        useSuperUser();
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)));
    }

    @Test
    public void testExplicitGrantListingAllPermissionsIncludesProxy()
    {
        String allPermissions = Arrays.stream(Permission.values())
                                      .map(Permission::name)
                                      .collect(Collectors.joining(", "));
        executeNet(format("GRANT %s ON ROLE %s TO %s", allPermissions, TARGET, PROXY));

        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)),
                      row(PROXY, PROXY, format("<role %s>", TARGET), "ALTER"),
                      row(PROXY, PROXY, format("<role %s>", TARGET), "DROP"),
                      row(PROXY, PROXY, format("<role %s>", TARGET), "AUTHORIZE"),
                      row(PROXY, PROXY, format("<role %s>", TARGET), "DESCRIBE"),
                      row(PROXY, PROXY, format("<role %s>", TARGET), "PROXY"));
    }

    @Test
    public void testPreparedRevokeAllAcrossDifferentCallers()
    {
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", CREATOR, PASSWORD));
        executeNet(format("GRANT ALL PERMISSIONS ON ROLE %s TO %s", TARGET, CREATOR));
        executeNet(format("GRANT ALL PERMISSIONS ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, PROXY));

        String revokeAll = format("REVOKE ALL PERMISSIONS ON ROLE %s FROM %s", TARGET, PROXY);

        // First execute prepared REVOKE ALL as CREATOR (no PROXY) -> preserves PROXY
        useUser(CREATOR, PASSWORD);
        sessionNet().execute(sessionNet().prepare(revokeAll).bind());

        useSuperUser();
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)),
                      row(PROXY, PROXY, format("<role %s>", TARGET), "PROXY"));

        // Re-executing the same prepared statement as superuser (has PROXY) must still revoke PROXY
        sessionNet().execute(sessionNet().prepare(revokeAll).bind());
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)));
    }

    @Test
    public void testPermissionAllSetsConsistency()
    {
        assertEquals(EnumSet.allOf(Permission.class), Permission.ALL);
        assertEquals(Permission.ALL, Sets.union(Permission.ALL_FOR_GRANT, Permission.EXPLICIT_GRANT_ONLY));
        assertTrue(Collections.disjoint(Permission.ALL_FOR_GRANT, Permission.EXPLICIT_GRANT_ONLY));
    }

    @Test
    public void testListShowsProxyOnlyWhenRequested()
    {
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("GRANT DESCRIBE ON ROLE %s TO %s", TARGET, PROXY));

        // unfiltered listing also includes PROXY grants
        assertTrue(executeNet("LIST ALL PERMISSIONS").all().stream().anyMatch(r -> r.getString("role").equals(PROXY)
                                                                                   && r.getString("permission").equals("PROXY")));
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)),
                      row(PROXY, PROXY, "<role target>", "DESCRIBE"),
                      row(PROXY, PROXY, "<role target>", "PROXY"));
        assertRowsNet(executeNet(format("LIST DESCRIBE OF %s", PROXY)),
                      row(PROXY, PROXY, "<role target>", "DESCRIBE"));
    }

    @Test
    public void testCreatorIsNotGrantedProxy()
    {
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", CREATOR,
                          PASSWORD));
        executeNet(format("GRANT CREATE ON ALL ROLES TO %s", CREATOR));

        useUser(CREATOR, PASSWORD);
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", CHILD, PASSWORD));

        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", CREATOR)),
                      row(CREATOR, CREATOR, "<all roles>", "CREATE"),
                      row(CREATOR, CREATOR, "<role child>", "ALTER"),
                      row(CREATOR, CREATOR, "<role child>", "DROP"),
                      row(CREATOR, CREATOR, "<role child>", "AUTHORIZE"),
                      row(CREATOR, CREATOR, "<role child>", "DESCRIBE"));
    }

    @Test
    public void testSuperuserHasProxyOnAnyRole()
    {
        AuthenticatedUser superuser = new AuthenticatedUser(PasswordDefaultRoleInitializer.DEFAULT_SUPERUSER_NAME);
        IAuthorizer authorizer = DatabaseDescriptor.getAuthorizer();

        assertTrue(authorizer.authorize(superuser, RoleResource.role(TARGET)).contains(Permission.PROXY));
        assertTrue(authorizer.authorize(superuser, RoleResource.root()).contains(Permission.PROXY));
    }


    @Test
    public void testDropRoleRemovesProxyGrants()
    {
        // dropping the target removes grants on it
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("DROP ROLE %s", TARGET));
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)));

        // dropping the grantee removes grants held by it
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", TARGET, PASSWORD));
        executeNet(format("GRANT PROXY ON ROLE %s TO %s", TARGET, PROXY));
        executeNet(format("DROP ROLE %s", PROXY));
        executeNet(format("CREATE ROLE %s WITH login = true AND password = '%s'", PROXY, PASSWORD));
        assertRowsNet(executeNet(format("LIST ALL PERMISSIONS OF %s", PROXY)));
    }

    @Test
    public void testGrantProxyOnSuperuserGuardrailAndAllRolesExclusion()
    {
        String su = "su_target";
        executeNet(format("DROP ROLE IF EXISTS %s", su));
        executeNet(format("CREATE ROLE %s WITH superuser = true AND login = true AND password = '%s'", su, PASSWORD));
        try
        {
            // Blocked by default even for a superuser
            assertThatThrownBy(() -> executeNet(format("GRANT PROXY ON ROLE %s TO %s", su, PROXY)))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("Proxy execution as a superuser is not allowed");

            Guardrails.instance.setProxySuperuserEnabled(true);
            try
            {
                // Ordinary role with AUTHORIZE + PROXY ON ALL ROLES still cannot grant PROXY on a superuser
                executeNet(format("GRANT AUTHORIZE ON ALL ROLES TO %s", PROXY));
                executeNet(format("GRANT PROXY ON ALL ROLES TO %s", PROXY));
                useUser(PROXY, PASSWORD);
                assertThatThrownBy(() -> executeNet(format("GRANT PROXY ON ROLE %s TO %s", su, PROXY)))
                .isInstanceOf(UnauthorizedException.class);

                // Superuser can grant explicit PROXY ON ROLE <su> once the guardrail is enabled
                useSuperUser();
                executeNet(format("GRANT PROXY ON ROLE %s TO %s", su, PROXY));
                assertRowsNet(executeNet(format("LIST PROXY ON ROLE %s OF %s", su, PROXY)),
                              row(PROXY, PROXY, "<all roles>", "PROXY"),
                              row(PROXY, PROXY, format("<role %s>", su), "PROXY"));
            }
            finally
            {
                Guardrails.instance.setProxySuperuserEnabled(false);
                useSuperUser();
            }
        }
        finally
        {
            executeNet(format("DROP ROLE IF EXISTS %s", su));
        }
    }
}
