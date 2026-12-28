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

package org.apache.cassandra.cql3.ast;

import java.util.EnumSet;

import org.junit.Test;

import org.apache.cassandra.auth.DataResource;
import org.apache.cassandra.auth.Permission;
import org.apache.cassandra.auth.RoleResource;
import org.apache.cassandra.cql3.CQLFragmentParser;
import org.apache.cassandra.cql3.CqlParser;

import static org.assertj.core.api.Assertions.assertThat;

public class DCLTest
{
    private static void assertValidCQL(Statement stmt, String expected)
    {
        String cql = stmt.toCQL();
        assertThat(cql).isEqualTo(expected);
        CQLFragmentParser.parseAny(CqlParser::query, cql, "query");
    }

    @Test
    public void createRole()
    {
        assertValidCQL(CreateRole.builder("role_b").ifNotExists().login(false).build(),
                       "CREATE ROLE IF NOT EXISTS role_b WITH LOGIN = false");

        CreateRole full = CreateRole.builder("su")
                                    .ifNotExists()
                                    .superuser(true)
                                    .login(true)
                                    .password("p'w")
                                    .build();
        assertValidCQL(full, "CREATE ROLE IF NOT EXISTS su WITH SUPERUSER = true AND LOGIN = true AND PASSWORD = 'p''w'");
        assertThat(full.toCQL(new CQLFormatter.PrettyPrint()))
            .isEqualTo("CREATE ROLE IF NOT EXISTS su\nWITH SUPERUSER = true AND LOGIN = true AND PASSWORD = 'p''w'");
    }

    @Test
    public void roleMembership()
    {
        assertValidCQL(RoleMembership.grant("role_a", "alice"), "GRANT role_a TO alice");
        assertValidCQL(RoleMembership.revoke("role_a", "alice"), "REVOKE role_a FROM alice");
        assertValidCQL(RoleMembership.grant("select", "from"), "GRANT \"select\" TO \"from\"");
    }

    @Test
    public void permissionManagement()
    {
        assertValidCQL(PermissionManagement.grant(Permission.SELECT, DataResource.table("auth_ks", "tbl"), "alice"),
                       "GRANT SELECT ON TABLE auth_ks.tbl TO alice");
        assertValidCQL(PermissionManagement.grantAll(DataResource.root(), "alice"),
                       "GRANT ALL PERMISSIONS ON ALL KEYSPACES TO alice");
        assertValidCQL(PermissionManagement.grant(EnumSet.of(Permission.SELECT, Permission.MODIFY), DataResource.keyspace("auth_ks"), "alice"),
                       "GRANT SELECT, MODIFY ON KEYSPACE auth_ks TO alice");
        assertValidCQL(PermissionManagement.revoke(Permission.PROXY, RoleResource.role("su"), "alice"),
                       "REVOKE PROXY ON ROLE su FROM alice");
        assertValidCQL(PermissionManagement.revokeAll(RoleResource.root(), "alice"),
                       "REVOKE ALL PERMISSIONS ON ALL ROLES FROM alice");
        assertValidCQL(PermissionManagement.grant(Permission.SELECT, DataResource.allTables("auth_ks"), "alice"),
                       "GRANT SELECT ON ALL TABLES IN KEYSPACE auth_ks TO alice");
    }

    @Test
    public void listPermissions()
    {
        assertValidCQL(ListPermissions.allOf("alice"), "LIST ALL PERMISSIONS OF alice");
        assertValidCQL(ListPermissions.of(Permission.PROXY, "alice"), "LIST PROXY OF alice");
        assertValidCQL(ListPermissions.builder()
                                      .permission(Permission.SELECT)
                                      .on(DataResource.table("auth_ks", "tbl"))
                                      .of("alice")
                                      .norecursive()
                                      .build(),
                       "LIST SELECT ON TABLE auth_ks.tbl OF alice NORECURSIVE");
    }

    @Test
    public void visitRenamesRoleSymbols()
    {
        Visitor rename = new Visitor()
        {
            @Override
            public ReferenceExpression visit(ReferenceExpression r)
            {
                if (r instanceof Symbol && "alice".equals(((Symbol) r).symbol))
                    return DCL.role("bob");
                return r;
            }
        };

        assertValidCQL(CreateRole.builder("alice").login(true).build().visit(rename),
                       "CREATE ROLE bob WITH LOGIN = true");
        assertValidCQL(RoleMembership.grant("role_a", "alice").visit(rename),
                       "GRANT role_a TO bob");
        assertValidCQL(RoleMembership.revoke("alice", "role_a").visit(rename),
                       "REVOKE bob FROM role_a");
        assertValidCQL(PermissionManagement.grant(Permission.PROXY, RoleResource.role("alice"), "alice").visit(rename),
                       "GRANT PROXY ON ROLE bob TO bob");
        assertValidCQL(PermissionManagement.revokeAll(RoleResource.role("alice"), "alice").visit(rename),
                       "REVOKE ALL PERMISSIONS ON ROLE bob FROM bob");
        assertValidCQL(ListPermissions.builder().on(RoleResource.role("alice")).of("alice").build().visit(rename),
                       "LIST ALL PERMISSIONS ON ROLE bob OF bob");
    }
}
