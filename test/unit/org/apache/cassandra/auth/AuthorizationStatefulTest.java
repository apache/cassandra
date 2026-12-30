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

import java.io.IOException;
import java.net.InetAddress;
import java.nio.file.Files;
import java.util.ArrayDeque;
import java.util.Collections;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.datastax.driver.core.BatchStatement;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.ServerSideTimestampGenerator;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.InvalidQueryException;
import com.datastax.driver.core.exceptions.UnauthorizedException;
import com.google.common.collect.Sets;
import com.google.common.net.InetAddresses;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;

import accord.utils.Gen;
import accord.utils.Gens;
import accord.utils.Property;
import accord.utils.RandomSource;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.audit.AuditLogEntry;
import org.apache.cassandra.audit.AuditLogEntryType;
import org.apache.cassandra.audit.AuditLogManager;
import org.apache.cassandra.audit.AuditLogOptions;
import org.apache.cassandra.audit.InMemoryAuditLogger;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.ast.Conditional;
import org.apache.cassandra.cql3.ast.CreateRole;
import org.apache.cassandra.cql3.ast.ListPermissions;
import org.apache.cassandra.cql3.ast.Literal;
import org.apache.cassandra.cql3.ast.Mutation;
import org.apache.cassandra.cql3.ast.PermissionManagement;
import org.apache.cassandra.cql3.ast.Resource;
import org.apache.cassandra.cql3.ast.RoleMembership;
import org.apache.cassandra.cql3.ast.Select;
import org.apache.cassandra.cql3.ast.Statement;
import org.apache.cassandra.cql3.ast.Symbol;
import org.apache.cassandra.cql3.ast.TableReference;
import org.apache.cassandra.cql3.ast.Use;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.CassandraDaemon;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.LoggingCommand;

import static accord.utils.Property.commands;
import static accord.utils.Property.stateful;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Stateful property-based test verifying Cassandra's role graph acyclicity,
 * transitive role inheritance, and permission hierarchies against an in-memory oracle model.
 */
public class AuthorizationStatefulTest extends CQLTester
{
    private static final String KS = "auth_ks";
    private static final String TBL = "tbl";
    private static final String ISOLATED_TBL = "tbl_isolated";
    private static final TableMetadata TBL_METADATA = tableMetadata(TBL);
    private static final TableMetadata ISOLATED_TBL_METADATA = tableMetadata(ISOLATED_TBL);
    private static final Symbol COL_ID = new Symbol("id", Int32Type.instance);
    private static final Symbol COL_VAL = new Symbol("val", UTF8Type.instance);

    private static TableMetadata tableMetadata(String name)
    {
        return TableMetadata.builder(KS, name)
                            .addPartitionKeyColumn("id", Int32Type.instance)
                            .addRegularColumn("val", UTF8Type.instance)
                            .build();
    }
    private static final String USER = "alice";
    private static final String PASSWORD = "alice_password";
    private static final String CLEAR_VAL = "sensitive";
    private static final String MASKED_VAL = "redacted";
    private static final String WRITTEN_VAL = "written";
    private static final String ROLE_A = "role_a";
    private static final String ROLE_B = "role_b";
    private static final String SU = "su";
    private static final String PROXY_CLIENT_IP = "127.0.0.1";
    private static String auditLogsDir;
    private static final InetAddress PROXY_CLIENT_ADDR = InetAddresses.forString(PROXY_CLIENT_IP);
    private static final List<String> ALL_ROLES = List.of(USER, ROLE_A, ROLE_B, SU);
    private static final List<String> LOGIN_ROLES = List.of(USER, ROLE_A, SU);
    private static final List<IResource> ALL_RESOURCES = List.of(
        DataResource.root(), DataResource.keyspace(KS), DataResource.allTables(KS),
        DataResource.table(KS, TBL), DataResource.table(KS, ISOLATED_TBL),
        RoleResource.root(), RoleResource.role(ROLE_A), RoleResource.role(ROLE_B),
        RoleResource.role(USER), RoleResource.role(SU)
    );
    private static final List<String> USE_KEYSPACES = List.of(KS, "system", "system_auth", "system_schema");
    private static final Set<String> EXCLUDED_KEYSPACES = Set.of("system", "system_schema", "system_virtual_schema");
    // CQLTester reuses one driver session per user accross all examples
    private final Map<String, String> sessionKeyspace = new HashMap<>();

    @BeforeClass
    public static void setUpAuth() throws IOException
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setDynamicDataMaskingEnabled(true);
        DatabaseDescriptor.setRolesValidity(0);

        AuditLogOptions options = new AuditLogOptions();
        auditLogsDir = Files.createTempDirectory("AuthorizationStatefulTest").toString();
        options.audit_logs_dir = auditLogsDir;
        options.enabled = true;
        options.logger = new ParameterizedClass("InMemoryAuditLogger", null);
        DatabaseDescriptor.setAuditLoggingOptions(options);

        ClusterMetadataTestHelper.reconfigureCms(ReplicationParams.ntsMeta(Collections.singletonMap(DatabaseDescriptor.getLocalDataCenter(), 1)));
        ServerTestUtils.markCMS();
        requireAuthentication();
        requireNetwork(server -> {}, cluster -> cluster.withTimestampGenerator(ServerSideTimestampGenerator.INSTANCE));
        CassandraDaemon.getInstanceForTesting().setupVirtualKeyspaces();
        AuditLogManager.instance.initialize();
        AuditLogManager.instance.enable(DatabaseDescriptor.getAuditLoggingOptions());
    }

    @AfterClass
    public static void tearDownAudit()
    {
        Guardrails.instance.setProxySuperuserEnabled(false);
        StorageService.instance.disableAuditLog();
    }

    @Before
    public void setupSchemaAndRoles()
    {
        Guardrails.instance.setProxySuperuserEnabled(false);
        useSuperUser();
        resetGrants();
        executeNet("CREATE KEYSPACE IF NOT EXISTS " + KS + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        executeNet("CREATE TABLE IF NOT EXISTS " + KS + '.' + TBL + " (id int PRIMARY KEY, val text MASKED WITH mask_replace('" + MASKED_VAL + "'))");
        executeNet("CREATE TABLE IF NOT EXISTS " + KS + '.' + ISOLATED_TBL + " (id int PRIMARY KEY, val text)");
        executeNet(updateVal(TBL_METADATA, 1, CLEAR_VAL, false));
        executeNet(CreateRole.builder(ROLE_A).ifNotExists().login(true).password(PASSWORD).build());
        executeNet(CreateRole.builder(ROLE_B).ifNotExists().login(false).build());
        executeNet(CreateRole.builder(SU).ifNotExists().superuser(true).login(true).password(PASSWORD).build());
        executeNet(CreateRole.builder(USER).ifNotExists().login(true).password(PASSWORD).build());
    }

    @Test
    public void test()
    {
        stateful().withExamples(400).withSteps(400)
                  .check(commands(() -> State::new)
                         .add(this::grantRole)
                         .add(this::revokeRole)
                         .add(this::grantDataPermission)
                         .add(this::revokeDataPermission)
                         .add(this::grantRolePermission)
                         .add(this::revokeRolePermission)
                         .add(this::grantAllPermissions)
                         .add(this::revokeAllPermissions)
                         .add(this::createRole)
                         .add(this::alterRole)
                         .add(this::dropRole)
                         .add(this::toggleProxySuperuserGuardrail)
                         .add(this::updateAuditUserFilter)
                         .add(this::useKeyspace)
                         .add(this::verifyRoleInheritance)
                         .add(this::verifyEffectivePerms)
                         .add(this::verifyListPermissions)
                         .add(this::verifyListSuperUsers)
                         .add(this::verifyListRoles)
                         .add(this::verifyDataMaskingQuery)
                         .add(this::verifyProxyExecution)
                         .destroyState(State::close)
                         .commandsTransformer(LoggingCommand.factory())
                         .onSuccess(onSuccess(logger))
                         .build());
    }

    private static final Gen<Gen<String>> ROLES_MIXED = Gens.mixedDistribution(ALL_ROLES);
    private static final Gen<Gen<String>> LOGIN_ROLES_MIXED = Gens.mixedDistribution(LOGIN_ROLES);
    private static final Gen<Gen<IResource>> ALL_RESOURCES_MIXED = Gens.mixedDistribution(ALL_RESOURCES);
    private static final Gen<Gen<IResource>> DATA_RESOURCES_MIXED = Gens.mixedDistribution(
        DataResource.root(), DataResource.keyspace(KS), DataResource.allTables(KS), DataResource.table(KS, TBL)
    );
    private static final Gen<Gen<Permission>> DATA_PERMS_MIXED = Gens.mixedDistribution(
        Permission.SELECT, Permission.MODIFY, Permission.ALTER, Permission.AUTHORIZE,
        Permission.DROP, Permission.UNMASK, Permission.SELECT_MASKED
    );

    private static final Gen<Gen<IResource>> ROLE_RESOURCE_MIXED = Gens.mixedDistribution(
        RoleResource.root(), RoleResource.role(ROLE_A), RoleResource.role(ROLE_B),
        RoleResource.role(USER), RoleResource.role(SU)
    );
    private static final Gen<Gen<Permission>> ROLE_PERMS_MIXED = Gens.mixedDistribution(
        Permission.ALTER, Permission.DROP, Permission.AUTHORIZE, Permission.DESCRIBE, Permission.PROXY
    );

    /**
     * Execution context for each stateful walk iteration, tracking the in-memory
     * oracle model and ensuring clean grant teardown on completion.
     */
    private class State implements AutoCloseable
    {
        final AuthModel model = new AuthModel();
        final Gen<String> rolesGen;
        final Gen<String> loginRolesGen;
        final Gen<IResource> dataResourcesGen;
        final Gen<Permission> dataPermsGen;
        final Gen<IResource> roleResourcesGen;
        final Gen<Permission> rolePermsGen;
        final Gen<IResource> allResourcesGen;

        State(RandomSource rs)
        {
            Guardrails.instance.setProxySuperuserEnabled(false);
            resetGrants();
            this.rolesGen = ROLES_MIXED.next(rs);
            this.loginRolesGen = LOGIN_ROLES_MIXED.next(rs);
            this.dataResourcesGen = DATA_RESOURCES_MIXED.next(rs);
            this.dataPermsGen = DATA_PERMS_MIXED.next(rs);
            this.roleResourcesGen = ROLE_RESOURCE_MIXED.next(rs);
            this.rolePermsGen = ROLE_PERMS_MIXED.next(rs);
            this.allResourcesGen = ALL_RESOURCES_MIXED.next(rs);
            applyAuditUserFilter(Collections.emptySet(), Collections.emptySet());
        }

        @Override
        public void close()
        {
            try
            {
                verifyAll(model);
            }
            finally
            {
                Guardrails.instance.setProxySuperuserEnabled(false);
                applyAuditUserFilter(Collections.emptySet(), Collections.emptySet());
                resetGrants();
            }
        }
    }

    private static String pickCaller(RandomSource rs, State state)
    {
        return rs.nextBoolean() ? state.loginRolesGen.next(rs) : null;
    }

    private static String pickProxyTarget(RandomSource rs, State state, @Nullable String caller)
    {
        return caller != null && rs.nextBoolean() ? state.rolesGen.next(rs) : null;
    }

    private static String delegatedLabel(@Nullable String caller, @Nullable String proxyTarget, String cql)
    {
        if (caller == null)
            return cql;
        String who = proxyTarget == null ? caller : caller + " -> " + proxyTarget;
        return String.format("Delegated (%s): %s", who, cql);
    }

    private void runAs(AuthModel model, @Nullable String caller, @Nullable String proxyTarget, String cql, Consumer<String> action)
    {
        try
        {
            if (caller != null)
                useUser(caller, PASSWORD);
            else
                useSuperUser();

            if (proxyTarget != null)
            {
                Assert.assertNotNull(caller);
                if (!model.canProxy(caller, proxyTarget))
                {
                    assertProxyRefused(model, caller, proxyTarget, new SimpleStatement(cql), model.isBlockedBySuperuserGuardrail(caller, proxyTarget));
                    return;
                }
            }
            String effectiveUser = proxyTarget != null ? proxyTarget : caller;
            action.accept(effectiveUser);
        }
        finally
        {
            useSuperUser();
        }
    }

    private Property.Command<State, Void, ?> grantRole(RandomSource rs, State state)
    {
        return roleMembership(rs, state, true);
    }

    private Property.Command<State, Void, ?> revokeRole(RandomSource rs, State state)
    {
        return roleMembership(rs, state, false);
    }

    private Property.Command<State, Void, ?> roleMembership(RandomSource rs, State state, boolean grant)
    {
        String role = state.rolesGen.next(rs);
        String grantee = state.rolesGen.next(rs);
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        RoleMembership stmt = grant ? RoleMembership.grant(role, grantee)
                                    : RoleMembership.revoke(role, grantee);

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, stmt.toCQL()), s -> {
            runAs(s.model, caller, proxyTarget, stmt.toCQL(), effectiveUser -> {
                boolean authorized = effectiveUser == null
                                     || s.model.hasPermission(effectiveUser, Permission.AUTHORIZE, RoleResource.role(role));
                boolean legal = s.model.roleExists(role) && s.model.roleExists(grantee)
                                && (grant ? s.model.roles.isLegalGrant(grantee, role)
                                          : s.model.roles.isLegalRevoke(grantee, role));

                if (!authorized)
                    assertUnauthorized(s.model, caller, proxyTarget, stmt.toCQL());
                else if (!legal)
                    assertRejected(s.model, caller, proxyTarget, stmt.toCQL());
                else
                {
                    executeQuery(stmt, proxyTarget);
                    assertSingleAuditEntry(s.model, caller, proxyTarget, grant ? AuditLogEntryType.GRANT : AuditLogEntryType.REVOKE, true);
                    if (grant)
                        s.model.roles.applyGrant(grantee, role);
                    else
                        s.model.roles.applyRevoke(grantee, role);
                }
            });
        });
    }

    private void executeAndValidateGrant(State s, Statement stmt, @Nullable String proxyTarget, String grantee, Permission perm, IResource resource)
    {
        boolean alreadyHad = s.model.permissions.get(grantee).hasDirectGrant(perm, resource);
        ResultSet res = executeQuery(stmt, proxyTarget);
        if (alreadyHad)
            assertWarningsEquals(res, String.format("Role '%s' was already granted %s on %s", grantee, perm.name(), resource));
        else
            assertTrue("Expected no client warnings but got: " + res.getExecutionInfo().getWarnings(),
                       res.getExecutionInfo().getWarnings().isEmpty());
    }

    private void executeAndValidateRevoke(State s, Statement stmt, @Nullable String proxyTarget, String grantee, Permission perm, IResource resource)
    {
        boolean had = s.model.permissions.get(grantee).hasDirectGrant(perm, resource);
        ResultSet res = executeQuery(stmt, proxyTarget);
        if (!had)
            assertWarningsEquals(res, String.format("Role '%s' was not granted %s on %s", grantee, perm.name(), resource));
        else
            assertTrue("Expected no client warnings but got: " + res.getExecutionInfo().getWarnings(),
                       res.getExecutionInfo().getWarnings().isEmpty());
    }

    private Property.Command<State, Void, ?> grantDataPermission(RandomSource rs, State state)
    {
        return grantPermission(rs, state, state.dataPermsGen, state.dataResourcesGen);
    }

    private Property.Command<State, Void, ?> grantRolePermission(RandomSource rs, State state)
    {
        return grantPermission(rs, state, state.rolePermsGen, state.roleResourcesGen);
    }

    private Property.Command<State, Void, ?> grantPermission(RandomSource rs, State state,
                                                             Gen<Permission> permsGen, Gen<IResource> resourcesGen)
    {
        Permission perm = permsGen.next(rs);
        IResource resource = resourcesGen.next(rs);
        String grantee = state.rolesGen.next(rs);
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        PermissionManagement stmt = PermissionManagement.grant(perm, resource, grantee);

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, stmt.toCQL()), s -> {
            runAs(s.model, caller, proxyTarget, stmt.toCQL(), effectiveUser -> {
                boolean authorized = effectiveUser == null
                                     || (s.model.hasPermission(effectiveUser, Permission.AUTHORIZE, resource)
                                         && s.model.hasPermission(effectiveUser, perm, resource));
                boolean blockedByGuardrail = perm == Permission.PROXY
                                             && resource instanceof RoleResource
                                             && resource.hasParent()
                                             && s.model.isEffectiveSuperuser(((RoleResource) resource).getRoleName())
                                             && !s.model.proxySuperuserEnabled;

                if (!authorized)
                    assertUnauthorized(s.model, caller, proxyTarget, stmt.toCQL());
                else if (!s.model.roleExists(grantee) || s.model.resourceDoesNotExist(resource) || blockedByGuardrail)
                    assertRejected(s.model, caller, proxyTarget, stmt.toCQL());
                else
                {
                    executeAndValidateGrant(s, stmt, proxyTarget, grantee, perm, resource);
                    assertSingleAuditEntry(s.model, caller, proxyTarget, AuditLogEntryType.GRANT);
                    s.model.permissions.get(grantee).grant(perm, resource);
                }
            });
        });
    }

    private Property.Command<State, Void, ?> revokeDataPermission(RandomSource rs, State state)
    {
        return revokePermission(rs, state, state.dataPermsGen, state.dataResourcesGen);
    }

    private Property.Command<State, Void, ?> revokeRolePermission(RandomSource rs, State state)
    {
        return revokePermission(rs, state, state.rolePermsGen, state.roleResourcesGen);
    }

    private Property.Command<State, Void, ?> revokePermission(RandomSource rs, State state,
                                                              Gen<Permission> permsGen, Gen<IResource> resourcesGen)
    {
        Permission perm = permsGen.next(rs);
        IResource resource = resourcesGen.next(rs);
        String grantee = state.rolesGen.next(rs);
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        PermissionManagement stmt = PermissionManagement.revoke(perm, resource, grantee);

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, stmt.toCQL()), s -> {
            runAs(s.model, caller, proxyTarget, stmt.toCQL(), effectiveUser -> {
                boolean authorized = effectiveUser == null
                                     || (s.model.hasPermission(effectiveUser, Permission.AUTHORIZE, resource)
                                         && s.model.hasPermission(effectiveUser, perm, resource));

                if (!authorized)
                    assertUnauthorized(s.model, caller, proxyTarget, stmt.toCQL());
                else if (!s.model.roleExists(grantee) || s.model.resourceDoesNotExist(resource))
                    assertRejected(s.model, caller, proxyTarget, stmt.toCQL());
                else
                {
                    executeAndValidateRevoke(s, stmt, proxyTarget, grantee, perm, resource);
                    assertSingleAuditEntry(s.model, caller, proxyTarget, AuditLogEntryType.REVOKE);
                    s.model.permissions.get(grantee).revoke(perm, resource);
                }
            });
        });
    }

    private Property.Command<State, Void, ?> grantAllPermissions(RandomSource rs, State state)
    {
        return allPermissions(rs, state, true);
    }

    private Property.Command<State, Void, ?> revokeAllPermissions(RandomSource rs, State state)
    {
        return allPermissions(rs, state, false);
    }

    private Property.Command<State, Void, ?> allPermissions(RandomSource rs, State state, boolean grant)
    {
        IResource resource = rs.nextBoolean() ? state.dataResourcesGen.next(rs) : state.roleResourcesGen.next(rs);
        String grantee = state.rolesGen.next(rs);
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        PermissionManagement stmt = grant ? PermissionManagement.grantAll(resource, grantee)
                                          : PermissionManagement.revokeAll(resource, grantee);
        Set<Permission> required = grant ? Sets.difference(resource.applicablePermissions(), Permission.EXPLICIT_GRANT_ONLY)
                                         : resource.applicablePermissions();

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, stmt.toCQL()), s -> {
            runAs(s.model, caller, proxyTarget, stmt.toCQL(), effectiveUser -> {
                boolean authorized = effectiveUser == null
                                     || (s.model.hasPermission(effectiveUser, Permission.AUTHORIZE, resource)
                                         && required.stream().allMatch(p -> s.model.hasPermission(effectiveUser, p, resource)));

                if (!authorized)
                    assertUnauthorized(s.model, caller, proxyTarget, stmt.toCQL());
                else if (!s.model.roleExists(grantee) || s.model.resourceDoesNotExist(resource))
                    assertRejected(s.model, caller, proxyTarget, stmt.toCQL());
                else
                {
                    ResultSet res = executeQuery(stmt, proxyTarget);
                    assertSingleAuditEntry(s.model, caller, proxyTarget, grant ? AuditLogEntryType.GRANT : AuditLogEntryType.REVOKE);
                    assertTrue("Expected no client warnings for ALL but got: " + res.getExecutionInfo().getWarnings(),
                               res.getExecutionInfo().getWarnings().isEmpty());
                    if (grant)
                        s.model.permissions.get(grantee).grantAll(resource);
                    else
                        s.model.permissions.get(grantee).revokeAll(resource);
                }
            });
        });
    }

    private Property.Command<State, Void, ?> createRole(RandomSource rs, State state)
    {
        boolean isSuper = rs.nextBoolean();
        boolean canLogin = rs.nextBoolean();
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        CreateRole stmt = CreateRole.builder(ROLE_B).superuser(isSuper).login(canLogin).build();
        String cql = stmt.toCQL();

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, stmt.toCQL()), s -> {
           runAs(s.model, caller, proxyTarget, stmt.toCQL(), effectiveUser -> {
               boolean authorized = effectiveUser == null || (s.model.hasPermission(effectiveUser, Permission.CREATE, RoleResource.root()) && (!isSuper || s.model.isEffectiveSuperuser(effectiveUser)));

               if (!authorized)
                   assertUnauthorized(s.model, caller, proxyTarget, cql);
               else if (s.model.roleExists(ROLE_B))
                   assertRejected(s.model, caller, proxyTarget, cql);
               else
               {
                   executeQuery(stmt, proxyTarget);
                   assertSingleAuditEntry(s.model, caller, proxyTarget, AuditLogEntryType.CREATE_ROLE, true);
                   s.model.applyCreateRole(ROLE_B, isSuper, canLogin, effectiveUser);
               }
           });
        });
    }

    private Property.Command<State, Void, ?> alterRole(RandomSource rs, State state)
    {
        boolean alterSuper = rs.nextBoolean();
        String target = alterSuper ? state.rolesGen.next(rs) : ROLE_B;
        boolean value = rs.nextBoolean();
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        String cql = "ALTER ROLE " + target + " WITH " + (alterSuper ? "SUPERUSER = " : "LOGIN = ") + value;

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, cql), s -> {
            runAs(s.model, caller, proxyTarget, cql, effectiveUser -> {
                boolean authorized;
                if (alterSuper)
                    authorized = effectiveUser == null || (s.model.isEffectiveSuperuser(effectiveUser) && !s.model.roles.expectedInheritedRoles(effectiveUser).contains(RoleResource.role(target)));
                else
                    authorized = effectiveUser == null || s.model.isEffectiveSuperuser(effectiveUser) || (!effectiveUser.equals(target) && s.model.hasPermission(effectiveUser, Permission.ALTER, RoleResource.role(target)));

                if (!authorized)
                    assertUnauthorized(s.model, caller, proxyTarget, cql);
                else if (!s.model.roleExists(target))
                    assertRejected(s.model, caller, proxyTarget, cql);
                else
                {
                    executeAudited(new SimpleStatement(cql), proxyTarget);
                    assertSingleAuditEntry(s.model, caller, proxyTarget, AuditLogEntryType.ALTER_ROLE, true);
                    Set<String> set = alterSuper ? s.model.superusers : s.model.loginRoles;
                    if (value)
                        set.add(target);
                    else
                        set.remove(target);
                }
            });
        });
    }

    private Property.Command<State, Void, ?> dropRole(RandomSource rs, State state)
    {
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        String cql = "DROP ROLE " + ROLE_B;

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, cql), s -> {
            runAs(s.model, caller, proxyTarget, cql, effectiveUser -> {
                boolean authorized = effectiveUser == null || (s.model.hasPermission(effectiveUser, Permission.DROP, RoleResource.role(ROLE_B)) && (!s.model.roleExists(ROLE_B) || !s.model.isEffectiveSuperuser(ROLE_B) || s.model.isEffectiveSuperuser(effectiveUser)));

                if (!authorized)
                    assertUnauthorized(s.model, caller, proxyTarget, cql);
                else if (!s.model.roleExists(ROLE_B) || ROLE_B.equals(effectiveUser))
                    assertRejected(s.model, caller, proxyTarget, cql);
                else
                {
                    executeAudited(new SimpleStatement(cql), proxyTarget);
                    assertSingleAuditEntry(s.model, caller, proxyTarget, AuditLogEntryType.DROP_ROLE, true);
                    s.model.applyDropRole(ROLE_B);
                }
            });
        });
    }

    private Property.Command<State, Void, ?> toggleProxySuperuserGuardrail(RandomSource rs, State state)
    {
        boolean enabled = rs.nextBoolean();
        return new Property.SimpleCommand<>("Set proxy_superuser_enabled = " + enabled, s -> {
            Guardrails.instance.setProxySuperuserEnabled(enabled);
            s.model.proxySuperuserEnabled = enabled;
        });
    }

    private Property.Command<State, Void, ?> updateAuditUserFilter(RandomSource rs, State state)
    {
        int mode = rs.nextInt(0, 3); // 0 = no filter, 1 = included_users only, 2 = excluded_users only
        Set<String> picked = new HashSet<>();
        if (mode != 0)
        {
            picked.add(state.rolesGen.next(rs));
            if (rs.nextBoolean())
                picked.add(state.rolesGen.next(rs));
        }
        Set<String> included = mode == 1 ? Set.copyOf(picked) : Collections.emptySet();
        Set<String> excluded = mode == 2 ? Set.copyOf(picked) : Collections.emptySet();

        return new Property.SimpleCommand<>(String.format("Audit filter included=%s excluded=%s", included, excluded), s -> {
            applyAuditUserFilter(included, excluded);
            s.model.includedUsers = included;
            s.model.excludedUsers = excluded;
        });
    }

    private Property.Command<State, Void, ?> useKeyspace(RandomSource rs, State state)
    {
        String caller = state.loginRolesGen.next(rs);
        String ks = USE_KEYSPACES.get(rs.nextInt(USE_KEYSPACES.size()));
        String proxyTarget = rs.nextBoolean() ? null : state.rolesGen.next(rs);
        Use stmt = new Use(ks);
        String label = proxyTarget == null ? String.format("%s as %s", stmt.toCQL(), caller)
                                           : String.format("%s as %s -> %s", stmt.toCQL(), caller, proxyTarget);

        return new Property.SimpleCommand<>(label, s -> assertUseKeyspace(s.model, caller, proxyTarget, stmt));
    }

    private static ListPermissions listPermissionsStmt(@Nullable Permission perm, @Nullable IResource resource,
                                                       String roleName, boolean recursive)
    {
        ListPermissions.Builder builder = ListPermissions.builder().of(roleName);
        if (perm != null)
            builder.permission(perm);
        if (resource != null)
            builder.on(resource);
        if (!recursive)
            builder.norecursive();
        return builder.build();
    }

    private Property.Command<State, Void, ?> verifyListPermissions(RandomSource rs, State state)
    {
        String roleName = state.rolesGen.next(rs);
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        IResource resource = rs.nextBoolean() ? null : state.allResourcesGen.next(rs);
        boolean recursive = rs.nextBoolean();
        ListPermissions labelStmt = listPermissionsStmt(null, resource, roleName, recursive);
        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, labelStmt.toCQL()),
                                            s -> assertListPermissions(s.model, caller, proxyTarget, roleName, resource, recursive));
    }

    private Property.Command<State, Void, ?> verifyListSuperUsers(RandomSource rs, State state)
    {
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, "LIST SUPERUSERS"),
                                            s -> assertListSuperUsers(s.model, caller, proxyTarget));
    }

    private Property.Command<State, Void, ?> verifyListRoles(RandomSource rs, State state)
    {
        String caller = pickCaller(rs, state);
        String proxyTarget = pickProxyTarget(rs, state, caller);
        String target = rs.nextBoolean() ? null : state.rolesGen.next(rs);
        boolean recursive = rs.nextBoolean();
        String cql = "LIST ROLES" + (target == null ? "" : " OF " + target) + (recursive ? "" : " NORECURSIVE");

        return new Property.SimpleCommand<>(delegatedLabel(caller, proxyTarget, cql),
                                            s -> assertListRoles(s.model, caller, proxyTarget, target, recursive, cql));
    }

    private Property.Command<State, Void, ?> verifyRoleInheritance(RandomSource rs, State state)
    {
        String roleName  = state.rolesGen.next(rs);
        return new Property.SimpleCommand<>("Query inherited roles for " + roleName, s  -> {
            Set<RoleResource> expected = s.model.roleExists(roleName)
                                         ? s.model.roles.expectedInheritedRoles(roleName)
                                         : Collections.emptySet();
            Set<RoleResource> actual = DatabaseDescriptor.getRoleManager().getRoles(RoleResource.role(roleName), true);
            assertEquals("Role Mismatch for " + roleName, expected, actual);
        });
    }

    private Property.Command<State, Void, ?> verifyEffectivePerms(RandomSource rs, State state)
    {
        String roleName = state.rolesGen.next(rs);
        IResource resource = state.allResourcesGen.next(rs);

        return new Property.SimpleCommand<>("Query effective permissions for " + roleName + " on " + Resource.of(resource).toCQL(), s  -> {
           AuthenticatedUser auth = new AuthenticatedUser(roleName);
           assertPermissions(String.format("Permission mismatch for %s on %s", roleName, resource), s.model, auth, resource);
        });
    }

    private Property.Command<State, Void, ?> verifyDataMaskingQuery(RandomSource rs, State state)
    {
        boolean relative = rs.nextBoolean();
        return new Property.SimpleCommand<>(String.format("Query Data Masking Behavior for %s (%s)", USER, relative ? "relative" : "absolute"), s -> {
            assertMaskingBehavior(s.model, USER, null, DataResource.table(KS, TBL), relative);
        });
    }

    private Property.Command<State, Void, ?> verifyProxyExecution(RandomSource rs, State state)
    {
        String caller = state.loginRolesGen.next(rs);
        String target = state.rolesGen.next(rs);
        boolean relative = rs.nextBoolean();
        return new Property.SimpleCommand<>(String.format("ProxyExecute %s -> %s (%s)", caller, target, relative ? "relative" : "absolute"), s -> {
            assertProxyExecution(s.model, caller, target, DataResource.table(KS, TBL), relative);
        });
    }

    private void verifyAll(AuthModel model)
    {
        for (String roleName : ALL_ROLES)
        {
            Set<RoleResource> expected = model.roleExists(roleName)
                                         ? model.roles.expectedInheritedRoles(roleName)
                                         : Collections.emptySet();
            Set<RoleResource> actual = DatabaseDescriptor.getRoleManager()
                                                         .getRoles(RoleResource.role(roleName), true);
            assertEquals(String.format("Role mismatch for %s!", roleName), expected, actual);

            AuthenticatedUser auth = new AuthenticatedUser(roleName);
            for (IResource res : ALL_RESOURCES)
                assertPermissions(String.format("Permission mismatch for %s on %s!", roleName, res), model, auth, res);

            for (String caller : LOGIN_ROLES)
                assertListPermissions(model, caller, null, roleName, null, true);
        }
        DataResource tbl = DataResource.table(KS, TBL);
        assertMaskingBehavior(model, USER, null, tbl, false);
        assertMaskingBehavior(model, USER, null, tbl, true);
        for (String caller : LOGIN_ROLES)
        {
            assertListSuperUsers(model, caller, null);
            assertListRoles(model, caller, null, null, true, "LIST ROLES");
            for (String target : ALL_ROLES)
            {
                assertListRoles(model, caller, null, target, true, "LIST ROLES OF " + target);
                assertListRoles(model, caller, null, target, false, "LIST ROLES OF " + target + " NORECURSIVE");
                assertProxyExecution(model, caller, target, tbl, false);
                assertProxyExecution(model, caller, target, tbl, true);
            }
        }
    }

    private void assertPermissions(String message, AuthModel model, AuthenticatedUser user, IResource res)
    {
        assertEquals(message, model.expectedPermissions(user.getName(), res), getEffectivePermissions(user, res));
    }

    private void assertListPermissions(AuthModel model, @Nullable String caller, @Nullable String proxyTarget,
                                       String roleName, @Nullable IResource resource, boolean recursive)
    {
        ListPermissions allStmt = listPermissionsStmt(null, resource, roleName, recursive);
        runAs(model, caller, proxyTarget, allStmt.toCQL(), effectiveUser -> {
            boolean authorized = effectiveUser == null
                                 || model.roles.expectedInheritedRoles(effectiveUser).contains(RoleResource.role(roleName))
                                 || model.hasPermission(effectiveUser, Permission.DESCRIBE, RoleResource.role(roleName));
            if (!authorized)
            {
                assertUnauthorized(model, caller, proxyTarget, allStmt.toCQL());
                for (Permission p : Permission.values())
                    assertUnauthorized(model, caller, proxyTarget, listPermissionsStmt(p, resource, roleName, recursive).toCQL());
            }
            else if (!model.roleExists(roleName) || (resource != null && model.resourceDoesNotExist(resource)))
            {
                assertRejected(model, caller, proxyTarget, allStmt.toCQL());
                for (Permission p : Permission.values())
                    assertRejected(model, caller, proxyTarget, listPermissionsStmt(p, resource, roleName, recursive).toCQL());
            }
            else
            {
                assertListedRows(model, caller, proxyTarget, allStmt, model.expectedListed(roleName, Permission.ALL, resource, recursive));
                for (Permission p : Permission.values())
                    assertListedRows(model, caller, proxyTarget, listPermissionsStmt(p, resource, roleName, recursive),
                                     model.expectedListed(roleName, EnumSet.of(p), resource, recursive));
            }
        });
    }

    private void assertListSuperUsers(AuthModel model, @Nullable String caller, @Nullable String proxyTarget)
    {
        runAs(model, caller, proxyTarget, "LIST SUPERUSERS", effectiveUser -> {
            boolean authorized = effectiveUser == null || model.hasPermission(effectiveUser, Permission.DESCRIBE, RoleResource.root());
            if (!authorized)
            {
                assertUnauthorized(model, caller, proxyTarget, "LIST SUPERUSERS");
                return;
            }
            Set<String> expected = new HashSet<>();
            expected.add("cassandra");
            for (String role : ALL_ROLES)
                if (model.isEffectiveSuperuser(role))
                    expected.add(role);

            Set<String> actual = new HashSet<>();
            for (Row r : executeAudited(new SimpleStatement("LIST SUPERUSERS"), proxyTarget))
                actual.add(r.getString("role"));
            assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.LIST_SUPERUSERS, true);
            assertEquals("Mismatch for LIST SUPERUSERS", expected, actual);
        });
    }

    private void assertListRoles(AuthModel model, @Nullable String caller, @Nullable String proxyTarget,
                                 @Nullable String target, boolean recursive, String cql)
    {
        runAs(model, caller, proxyTarget, cql, effectiveUser -> {
            boolean hasRootDescribe = effectiveUser == null || model.hasPermission(effectiveUser, Permission.DESCRIBE, RoleResource.root());
            boolean authorized = target == null || hasRootDescribe || model.roles.expectedInheritedRoles(effectiveUser).contains(RoleResource.role(target));
            if (!authorized)
            {
                assertUnauthorized(model, caller, proxyTarget, cql);
                return;
            }
            if (target != null && !model.roleExists(target))
            {
                assertRejected(model, caller, proxyTarget, cql);
                return;
            }
            Set<String> expected = new HashSet<>();
            if (target == null && hasRootDescribe)
            {
                expected.add("cassandra");
                expected.addAll(model.existingRoles);
            }
            else
            {
                String of = target != null ? target : effectiveUser;
                Set<RoleResource> roles = recursive ? model.roles.expectedInheritedRoles(of) : model.roles.expectedDirectRoles(of);
                for (RoleResource role : roles)
                    expected.add(role.getRoleName());
            }
            Set<String> actual = new HashSet<>();
            for (Row r : executeAudited(new SimpleStatement(cql), proxyTarget))
            {
                String name = r.getString("role");
                actual.add(name);
                assertEquals("super mismatch for " + name, "cassandra".equals(name) || model.superusers.contains(name), r.getBool("super"));
                assertEquals("login mismatch for " + name, "cassandra".equals(name) || model.loginRoles.contains(name), r.getBool("login"));
            }
            assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.LIST_ROLES, true);
            assertEquals("Mismatch for " + cql, expected, actual);
        });
    }

    private void assertListedRows(AuthModel model, @Nullable String caller, @Nullable String proxyTarget,
                                  ListPermissions stmt, Set<List<String>> expected)
    {
        Set<List<String>> actual = new HashSet<>();
        for (Row r : executeQuery(stmt, proxyTarget))
            actual.add(List.of(r.getString("role"), r.getString("resource"), r.getString("permission")));
        assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.LIST_PERMISSIONS, true);
        assertEquals("Mismatch for " + stmt.toCQL(), expected, actual);
    }

    private static Queue<AuditLogEntry> auditLog()
    {
        return ((InMemoryAuditLogger) AuditLogManager.instance.getLogger()).internalQueue();
    }

    private static void applyAuditUserFilter(Set<String> included, Set<String> excluded)
    {
        AuditLogOptions opts = new AuditLogOptions();
        opts.audit_logs_dir = auditLogsDir;
        opts.enabled = true;
        opts.logger = new ParameterizedClass("InMemoryAuditLogger", null);
        opts.included_users = String.join(",", included);
        opts.excluded_users = String.join(",", excluded);
        AuditLogManager.instance.enable(opts);
    }

    private static SimpleStatement toDriverStatement(Statement stmt)
    {
        return new SimpleStatement(stmt.toCQL(), stmt.binds());
    }

    private ResultSet executeNet(Statement stmt)
    {
        return executeNet(getDefaultVersion(), stmt);
    }

    private ResultSet executeAudited(com.datastax.driver.core.Statement stmt, @Nullable String proxyTarget)
    {
        if (proxyTarget != null)
            stmt.setOutgoingPayload(Map.of("ProxyExecute", ByteBufferUtil.bytes(proxyTarget),
                                           "ProxyClientIP", ByteBufferUtil.bytes(PROXY_CLIENT_IP)));
        // Ensure the session is connected before clearing so LOGIN_SUCCESS is not captured
        Session session = sessionNet();
        auditLog().clear();
        return session.execute(stmt);
    }

    private ResultSet executeQuery(Statement stmt, @Nullable String proxyTarget)
    {
        return executeAudited(toDriverStatement(stmt), proxyTarget);
    }

    private void assertAuditIdentity(AuditLogEntry entry, String caller, @Nullable String expectedExecutedAs, @Nullable InetAddress expectedSource)
    {
        assertEquals("Audit user mismatch", caller, entry.getUser());
        assertEquals("Audit executed_as mismatch", expectedExecutedAs, entry.getExecutedAs());
        assertEquals("Audit executed_as_source mismatch", expectedSource, entry.getExecutedAsSource());
    }

    private static String formatEntries(List<AuditLogEntry> entries)
    {
        return entries.stream().map(AuditLogEntry::getLogString).collect(Collectors.joining(",", "[", "]"));
    }

    private static boolean isExcludedKeyspace(@Nullable String keyspace)
    {
        return keyspace != null && EXCLUDED_KEYSPACES.contains(keyspace);
    }

    private boolean isFailureFilteredByKeyspace(String caller, boolean isProxied)
    {
        return !isProxied && isExcludedKeyspace(sessionKeyspace.get(caller));
    }

    private void assertSingleAuditEntry(AuthModel model, @Nullable String caller, @Nullable String proxyTarget, AuditLogEntryType expectedType)
    {
        boolean failure = expectedType == AuditLogEntryType.UNAUTHORIZED_ATTEMPT || expectedType == AuditLogEntryType.REQUEST_FAILURE;
        assertSingleAuditEntry(model, caller, proxyTarget, expectedType, failure);
    }

    // TODO: DCL statements with AuditLogContext.keyspace == null (GRANT/REVOKE role, ALTER ROLE, LIST *)
    //  currently inherit the keyspace "ClientState.getRawKeyspace()" in AuditLogEntry.Builder.setKeyspace()
    //  and get dropped when the session keyspace is an excluded keyspace
    private void assertSingleAuditEntry(AuthModel model, @Nullable String caller, @Nullable String proxyTarget, AuditLogEntryType expectedType, boolean inheritsSessionKeyspace)
    {
        String auditCaller = caller != null ? caller : "cassandra";
        boolean isProxied = proxyTarget != null && !auditCaller.equals(proxyTarget);
        assertSingleAuditEntry(model, auditCaller,
                               isProxied ? proxyTarget : null,
                               isProxied ? PROXY_CLIENT_ADDR : null,
                               expectedType,
                               inheritsSessionKeyspace && isFailureFilteredByKeyspace(auditCaller, isProxied));
    }

    private void assertSingleAuditEntry(AuthModel model, String caller, @Nullable String expectedExecutedAs, @Nullable InetAddress expectedSource, AuditLogEntryType expectedType, boolean filteredByKeyspace)
    {
        List<AuditLogEntry> entries = auditLog().stream()
                                                .filter(e -> e.getType() != AuditLogEntryType.LOGIN_SUCCESS)
                                                .collect(Collectors.toList());
        if (filteredByKeyspace || model.shouldNotAudit(caller, expectedExecutedAs))
        {
            assertTrue("Expected audit entry to be filtered out, got: " + formatEntries(entries), entries.isEmpty());
            return;
        }
        assertEquals("Expected 1 audit entry, got: " + formatEntries(entries), 1, entries.size());
        AuditLogEntry entry = entries.get(0);
        assertAuditIdentity(entry, caller, expectedExecutedAs, expectedSource);
        assertEquals("Audit type mismatch", expectedType, entry.getType());
        if (expectedExecutedAs != null && (expectedType == AuditLogEntryType.UNAUTHORIZED_ATTEMPT || expectedType == AuditLogEntryType.REQUEST_FAILURE))
            assertNull("Proxied failure must not inherit session keyspace", entry.getKeyspace());
    }

    private void assertUseKeyspace(AuthModel model, String caller, @Nullable String proxyTarget, Use useStmt)
    {
        boolean isProxied = proxyTarget != null && !caller.equals(proxyTarget);
        String ks = useStmt.keyspace.symbol;
        String prevKs = sessionKeyspace.get(caller);

        try
        {
            useUser(caller, PASSWORD);
            if (!isProxied)
            {
                executeQuery(useStmt, proxyTarget);
                sessionKeyspace.put(caller, ks);
                assertSingleAuditEntry(model, caller, null, null, AuditLogEntryType.USE_KEYSPACE, isExcludedKeyspace(ks));
                sessionNet().execute(toDriverStatement(useStmt));
                auditLog().clear();
                return;
            }
            if (!model.canProxy(caller, proxyTarget))
            {
                assertProxyRefused(model, caller, proxyTarget, toDriverStatement(useStmt), model.isBlockedBySuperuserGuardrail(caller, proxyTarget));
            }
            else
            {
                try
                {
                    executeQuery(useStmt, proxyTarget);
                    fail(String.format("Expected InvalidQueryException for proxied %s (%s -> %s)", useStmt.toCQL(), caller, proxyTarget));
                }
                catch (InvalidQueryException e)
                {
                    assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.REQUEST_FAILURE);
                }
            }
            assertEquals("Proxied USE must not change session keyspace", prevKs, sessionNet().getLoggedKeyspace());
        }
        finally
        {
            useSuperUser();
        }
    }

    private void assertProxyRefused(AuthModel model, String caller, String target, com.datastax.driver.core.Statement stmt, boolean guardrailBlocked)
    {
        try
        {
            executeAudited(stmt, target);
            fail(String.format("Expected rejection because %s cannot proxy as %s", caller, target));
        }
        catch (InvalidQueryException e)
        {
            if (!guardrailBlocked)
                fail(String.format("Expected UnauthorizedException (not InvalidQueryException) for %s -> %s: %s", caller, target, e.getMessage()));
            assertSingleAuditEntry(model, caller, target, AuditLogEntryType.UNAUTHORIZED_ATTEMPT);
        }
        catch (UnauthorizedException e)
        {
            if(guardrailBlocked)
                fail(String.format("Expected InvalidQueryException (guardrail) for %s -> %s: %s", caller, target, e.getMessage()));
            assertSingleAuditEntry(model, caller, target, AuditLogEntryType.UNAUTHORIZED_ATTEMPT);
        }
    }

    private static BatchStatement buildWriteBatch(boolean relative)
    {
        BatchStatement batch = new BatchStatement();
        batch.add(toDriverStatement(updateVal(TBL_METADATA, 2, WRITTEN_VAL, relative)));
        batch.add(toDriverStatement(updateVal(ISOLATED_TBL_METADATA, 2, WRITTEN_VAL, relative)));
        return batch;
    }

    private void assertProxyExecution(AuthModel model, String caller, String target, DataResource targetTbl, boolean relative)
    {
        boolean isSelf = caller.equals(target);
        boolean canProxy = model.canProxy(caller, target);
        if (!canProxy)
        {
            boolean guardrailBlocked = model.isBlockedBySuperuserGuardrail(caller, target);
            try
            {
                useUser(caller, PASSWORD);
                assertProxyRefused(model, caller, target, toDriverStatement(selectVal(TBL_METADATA, 1, relative)), guardrailBlocked);
                assertProxyRefused(model, caller, target, buildWriteBatch(relative), guardrailBlocked);
            }
            finally
            {
                useSuperUser();
            }
            return;
        }
        String expectedExecutedAs = isSelf ? null : target;
        InetAddress expectedSource = isSelf ? null : PROXY_CLIENT_ADDR;
        assertMaskingBehavior(model, caller, target, targetTbl, relative);
        assertProxyWrite(model, caller, target, expectedExecutedAs, expectedSource, targetTbl, relative);
        assertProxyBatch(model, caller, target, expectedExecutedAs, expectedSource, targetTbl, DataResource.table(KS, ISOLATED_TBL), relative);
    }

    private void assertProxyWrite(AuthModel model, String caller, String proxyTarget,
                                  @Nullable String expectedExecutedAs, @Nullable InetAddress expectedSource,
                                  DataResource targetTbl, boolean relative)
    {
        boolean isProxied = expectedExecutedAs != null;
        boolean missingKeyspace = relative && (isProxied || !KS.equals(sessionKeyspace.get(caller)));
        boolean failureFiltered = isFailureFilteredByKeyspace(caller, isProxied);
        String effectiveUser = proxyTarget != null ? proxyTarget : caller;
        boolean canModify = model.expectedPermissions(effectiveUser, targetTbl).contains(Permission.MODIFY);
        try
        {
            useUser(caller, PASSWORD);
            executeQuery(updateVal(TBL_METADATA, 2, WRITTEN_VAL, relative), proxyTarget);
            if (missingKeyspace)
                fail(String.format("Expected InvalidQueryException for relative write as %s -> %s (sessionKs=%s)", caller, proxyTarget, sessionKeyspace.get(caller)));
            if (!canModify)
                fail(String.format("Expected UnauthorizedException because user %s lacks MODIFY on %s", effectiveUser, targetTbl));
            assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.UPDATE);
        }
        catch (InvalidQueryException e)
        {
            if (!missingKeyspace)
                fail(String.format("Unexpected InvalidQueryException on write for %s -> %s: %s", caller, proxyTarget, e.getMessage()));
            assertSingleAuditEntry(model, caller, expectedExecutedAs, expectedSource, AuditLogEntryType.REQUEST_FAILURE, failureFiltered);
        }
        catch (UnauthorizedException e)
        {
            if (missingKeyspace || canModify)
                fail(String.format("Unexpected UnauthorizedException: user %s should %s on %s", effectiveUser, missingKeyspace ? "fail with InvalidQueryException" : "have MODIFY", targetTbl));
            assertSingleAuditEntry(model, caller, expectedExecutedAs, expectedSource, AuditLogEntryType.UNAUTHORIZED_ATTEMPT, failureFiltered);
        }
        finally
        {
            useSuperUser();
        }
        if (!missingKeyspace && canModify)
        {
            assertEquals("Proxied write value mismatch!", WRITTEN_VAL,
                         executeNet(selectVal(TBL_METADATA, 2)).one().getString("val"));
            executeNet(deleteRow(TBL_METADATA, 2));
        }
    }

    private void assertProxyBatch(AuthModel model, String caller, String proxyTarget,
                                  @Nullable String expectedExecutedAs, @Nullable InetAddress expectedSource,
                                  DataResource tbl1, DataResource tbl2, boolean relative)
    {
        boolean isProxied = expectedExecutedAs != null;
        boolean missingKeyspace = relative && (isProxied || !KS.equals(sessionKeyspace.get(caller)));
        boolean failureFiltered = isFailureFilteredByKeyspace(caller, isProxied);
        String effectiveUser = proxyTarget != null ? proxyTarget : caller;
        boolean canModifyBoth = model.expectedPermissions(effectiveUser, tbl1).contains(Permission.MODIFY)
                                && model.expectedPermissions(effectiveUser, tbl2).contains(Permission.MODIFY);
        BatchStatement batch = buildWriteBatch(relative);
        try
        {
            useUser(caller, PASSWORD);
            executeAudited(batch, proxyTarget);
            if (missingKeyspace)
                fail(String.format("Expected InvalidQueryException for relative batch as %s -> %s (sessionKs=%s)", caller, proxyTarget, sessionKeyspace.get(caller)));
            if (!canModifyBoth)
                fail(String.format("Expected UnauthorizedException because user %s lacks MODIFY on both tables", effectiveUser));

            List<AuditLogEntry> batchEntries = auditLog().stream()
                                                         .filter(e -> e.getBatch() != null)
                                                         .collect(Collectors.toList());
            if (model.shouldNotAudit(caller, expectedExecutedAs))
            {
                assertTrue("Expected batch audit entries to be filtered out, got: " + formatEntries(batchEntries), batchEntries.isEmpty());
            }
            else
            {
                int expectedCount = failureFiltered ? 2 : 3;
                assertEquals("Expected " + expectedCount + " batch audit entries, got: " + formatEntries(batchEntries), expectedCount, batchEntries.size());
                for (AuditLogEntry e : batchEntries)
                    assertAuditIdentity(e, caller, expectedExecutedAs, expectedSource);
            }
        }
        catch (InvalidQueryException e)
        {
            if (!missingKeyspace)
                fail(String.format("Unexpected InvalidQueryException on batch for %s -> %s: %s", caller, proxyTarget, e.getMessage()));
            assertSingleAuditEntry(model, caller, expectedExecutedAs, expectedSource, AuditLogEntryType.REQUEST_FAILURE, failureFiltered);
        }
        catch (UnauthorizedException e)
        {
            if (missingKeyspace || canModifyBoth)
                fail(String.format("Unexpected UnauthorizedException on batch for %s: %s", effectiveUser, e.getMessage()));
            assertSingleAuditEntry(model, caller, expectedExecutedAs, expectedSource, AuditLogEntryType.UNAUTHORIZED_ATTEMPT, failureFiltered);
        }
        finally
        {
            useSuperUser();
        }
        if (!missingKeyspace && canModifyBoth)
        {
            assertEquals(WRITTEN_VAL, executeNet(selectVal(TBL_METADATA, 2)).one().getString("val"));
            assertEquals(WRITTEN_VAL, executeNet(selectVal(ISOLATED_TBL_METADATA, 2)).one().getString("val"));
            executeNet(deleteRow(TBL_METADATA, 2));
            executeNet(deleteRow(ISOLATED_TBL_METADATA, 2));
        }
        else
        {
            assertNull("Denied batch should not have written to " + TBL,
                       executeNet(selectVal(TBL_METADATA, 2)).one());
            assertNull("Denied batch should not have written to " + ISOLATED_TBL,
                       executeNet(selectVal(ISOLATED_TBL_METADATA, 2)).one());
        }
    }

    private void assertMaskingBehavior(AuthModel model, String caller, @Nullable String proxyTarget, DataResource targetTbl, boolean relative)
    {
        boolean isProxied = proxyTarget != null && !caller.equals(proxyTarget);
        boolean missingKeyspace = relative && (isProxied || !KS.equals(sessionKeyspace.get(caller)));
        boolean failureFiltered = isFailureFilteredByKeyspace(caller, isProxied);
        String expectedExecutedAs = isProxied ? proxyTarget : null;
        InetAddress expectedSource = isProxied ? PROXY_CLIENT_ADDR : null;
        String effectiveUser = proxyTarget != null ? proxyTarget : caller;
        Set<Permission> perms = model.expectedPermissions(effectiveUser, targetTbl);
        try
        {
            useUser(caller, PASSWORD);

            ResultSet rs = executeQuery(selectVal(TBL_METADATA, 1, relative), proxyTarget);
            if (missingKeyspace)
                fail(String.format("Expected InvalidQueryException for relative SELECT as %s -> %s (sessionKs=%s)", caller, proxyTarget, sessionKeyspace.get(caller)));
            if (!perms.contains(Permission.SELECT))
                fail(String.format("Expected UnauthorizedException because user %s lacks SELECT on %s", effectiveUser, targetTbl));
            assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.SELECT);

            String actualVal = rs.one().getString("val");
            String expectedVal = perms.contains(Permission.UNMASK) ? CLEAR_VAL : MASKED_VAL;
            assertEquals("Data masking mismatch!", expectedVal, actualVal);

            boolean canFilterMasked = perms.contains(Permission.SELECT_MASKED) || perms.contains(Permission.UNMASK);
            try
            {
                ResultSet filterRs = executeQuery(selectValFiltered(TBL_METADATA, CLEAR_VAL, relative), proxyTarget);
                if (!canFilterMasked)
                    fail(String.format("Expected UnauthorizedException: user %s lacks SELECT_MASKED or UNMASK to filter on masked column", effectiveUser));

                String filteredVal = filterRs.one().getString("val");
                assertEquals("Filtered masked value mismatch!", expectedVal, filteredVal);
            }
            catch (UnauthorizedException | InvalidQueryException e)
            {
                if (canFilterMasked)
                    fail("Unexpected exception filtering on masked column: " + e.getMessage());
            }
        }
        catch (InvalidQueryException e)
        {
            if (!missingKeyspace)
                fail(String.format("Unexpected InvalidQueryException for %s -> %s: %s", caller, proxyTarget, e.getMessage()));
            assertSingleAuditEntry(model, caller, expectedExecutedAs, expectedSource, AuditLogEntryType.REQUEST_FAILURE, failureFiltered);
        }
        catch (UnauthorizedException e)
        {
            if (missingKeyspace || perms.contains(Permission.SELECT))
                fail(String.format("Unexpected UnauthorizedException: caller %s (as %s) should %s on %s: %s",
                                   caller, effectiveUser, missingKeyspace ? "fail with InvalidQueryException" : "have SELECT", targetTbl, e.getMessage()));
            assertSingleAuditEntry(model, caller, expectedExecutedAs, expectedSource, AuditLogEntryType.UNAUTHORIZED_ATTEMPT, failureFiltered);
        }
        finally
        {
            useSuperUser();
        }
    }

    private Set<Permission> getEffectivePermissions(AuthenticatedUser user, IResource res)
    {
        return effectivePermissions(res, r -> DatabaseDescriptor.getAuthorizer().authorize(user, r));
    }

    private static Set<Permission> effectivePermissions(IResource res, Function<IResource, Set<Permission>> grantsOn)
    {
        Set<Permission> effective = EnumSet.noneOf(Permission.class);
        for (IResource r : Resources.chain(res))
            effective.addAll(grantsOn.apply(r));
        effective.retainAll(res.applicablePermissions());
        return effective;
    }

    private static TableReference tableRef(TableMetadata table, boolean relative)
    {
        return relative ? new TableReference(table.name) : TableReference.from(table);
    }

    private static Select selectVal(TableMetadata table, int id)
    {
        return selectVal(table, id, false);
    }

    private static Select selectVal(TableMetadata table, int id, boolean relative)
    {
        return Select.builder()
                     .table(tableRef(table, relative))
                     .selection(COL_VAL)
                     .value(COL_ID, Literal.of(id))
                     .build();
    }

    private static Select selectValFiltered(TableMetadata table, String val, boolean relative)
    {
        return Select.builder()
                     .table(tableRef(table, relative))
                     .selection(COL_VAL)
                     .value(COL_VAL, Literal.of(val))
                     .allowFiltering()
                     .build();
    }

    private static Mutation.Update updateVal(TableMetadata table, int id, String val, boolean relative)
    {
        return new Mutation.BasicUpdateBuilder(tableRef(table, relative))
               .set(COL_VAL, Literal.of(val))
               .where(COL_ID, Conditional.Where.Inequality.EQUAL, Literal.of(id))
               .build();
    }

    private static Mutation.Delete deleteRow(TableMetadata table, int id)
    {
        return Mutation.delete(table)
                       .value(COL_ID, Literal.of(id))
                       .build();
    }

    private void assertUnauthorized(AuthModel model, @Nullable String caller, @Nullable String proxyTarget, String cql)
    {
        try
        {
            executeAudited(new SimpleStatement(cql), proxyTarget);
            fail("Expected UnauthorizedException for: " + cql);
        }
        catch (UnauthorizedException expected)
        {
            assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.UNAUTHORIZED_ATTEMPT);
        }
    }

    private void assertRejected(AuthModel model, @Nullable String caller, @Nullable String proxyTarget, String cql)
    {
        try
        {
            executeAudited(new SimpleStatement(cql), proxyTarget);
            fail("Expected Cassandra to reject illegal operation: " + cql);
        }
        catch (InvalidQueryException expected)
        {
            assertSingleAuditEntry(model, caller, proxyTarget, AuditLogEntryType.REQUEST_FAILURE);
        }
    }

    private void resetGrants()
    {
        useSuperUser();
        executeNet(CreateRole.builder(ROLE_B).ifNotExists().login(false).build());
        for (String role : ALL_ROLES)
            for (IResource target : ALL_RESOURCES)
                executeIgnoringInvalid(PermissionManagement.revokeAll(target, role));

        for (String r1 : ALL_ROLES)
            for (String r2 : ALL_ROLES)
                if (!r1.equals(r2))
                    executeIgnoringInvalid(RoleMembership.revoke(r1, r2));

        for (String role : ALL_ROLES)
            executeNet("ALTER ROLE IF EXISTS " + role + " WITH SUPERUSER = " + SU.equals(role) + " AND LOGIN = " + LOGIN_ROLES.contains(role));

        auditLog().clear();
    }

    private void executeIgnoringInvalid(Statement stmt)
    {
        try
        {
            executeNet(stmt);
        }
        catch (InvalidQueryException ignored)
        {
            // Ignore when revoking a non-existent grant during cleanup
        }
    }

    protected <S> Property.StatefulSuccess<S, Void> onSuccess(Logger logger)
    {
        return (state, sut, history) -> logger.info("Successful for the following:\nHistory:\n{}", Property.formatList("\t\t", history));
    }

    private static class AuthModel
    {
        final RoleGraphModel roles = new RoleGraphModel();
        final Map<String, PermissionsModel> permissions = Map.of(USER, new PermissionsModel(),
                                                                 ROLE_A, new PermissionsModel(),
                                                                 ROLE_B, new PermissionsModel(),
                                                                 SU, new PermissionsModel());
        boolean proxySuperuserEnabled = false;
        Set<String> includedUsers = Collections.emptySet();
        Set<String> excludedUsers = Collections.emptySet();
        final Set<String> superusers = new HashSet<>(Set.of(SU));
        final Set<String> loginRoles = new HashSet<>(LOGIN_ROLES);
        final Set<String> existingRoles = new HashSet<>(ALL_ROLES);

        boolean roleExists(String role)
        {
            return existingRoles.contains(role);
        }

        boolean resourceDoesNotExist(IResource res)
        {
            return res instanceof RoleResource && res.hasParent() && !roleExists(((RoleResource) res).getRoleName());
        }

        boolean isEffectiveSuperuser(String user)
        {
            return roles.expectedInheritedRoles(user).stream().anyMatch(r -> superusers.contains(r.getRoleName()));
        }

        Set<Permission> expectedPermissions(String user, IResource res)
        {
            if (isEffectiveSuperuser(user))
                return res.applicablePermissions();

            Set<Permission> expected = EnumSet.noneOf(Permission.class);
            for (RoleResource r : roles.expectedInheritedRoles(user))
                expected.addAll(permissions.get(r.getRoleName()).expectedPermissions(res));
            return expected;
        }

        boolean hasPermission(String user, Permission perm, IResource res)
        {
            if (isEffectiveSuperuser(user))
                return res.applicablePermissions().contains(perm);

            // Mirrors ClientState.hasPermission: GRANT PROXY ON ALL ROLES excludes superusers
            if (perm == Permission.PROXY && res instanceof RoleResource && res.hasParent()
                && isEffectiveSuperuser(((RoleResource) res).getRoleName()))
            {
                for (RoleResource r : roles.expectedInheritedRoles(user))
                    if (permissions.get(r.getRoleName()).hasDirectGrant(Permission.PROXY, res))
                        return true;
                return false;
            }
            return expectedPermissions(user, res).contains(perm);
        }

        boolean isBlockedBySuperuserGuardrail(String caller, String target)
        {
            if (caller.equals(target) || isEffectiveSuperuser(caller))
                return false;
            RoleResource targetRes = RoleResource.role(target);
            return isEffectiveSuperuser(target) && hasPermission(caller, Permission.PROXY, targetRes) && !proxySuperuserEnabled;
        }

        boolean canProxy(String caller, String target)
        {
            if (caller.equals(target))
                return true;
            if (!loginRoles.contains(target))
                return false;
            if (isEffectiveSuperuser(caller))
                return true;
            RoleResource targetRes = RoleResource.role(target);
            if (!hasPermission(caller, Permission.PROXY, targetRes))
                return false;
            return !isEffectiveSuperuser(target) || proxySuperuserEnabled;
        }

        Set<List<String>> expectedListed(String grantee, Set<Permission> filter, @Nullable IResource resource, boolean recursive)
        {
            // TODO: CASSANDRA-21993 - recursive LIST PERMISSIONS walks Resources.chain(resource) blindly
            //  and reports parent wildcard grants (<all roles>/<all keyspaces>) even when excluded.
            Set<IResource> targetResources = resource == null ? null : recursive ? new HashSet<>(Resources.chain(resource)) : Collections.singleton(resource);
            Set<List<String>> rows = new HashSet<>();
            for (RoleResource r : roles.expectedInheritedRoles(grantee))
            {
                String roleName = r.getRoleName();
                for (Map.Entry<IResource, Set<Permission>> entry : permissions.get(roleName).directGrants.entrySet())
                {
                    if (targetResources != null && !targetResources.contains(entry.getKey()))
                        continue;
                    String resName = entry.getKey().toString();
                    for (Permission p : entry.getValue())
                        if (filter.contains(p))
                            rows.add(List.of(roleName, resName, p.name()));
                }
            }
            return rows;
        }

        void applyCreateRole(String role, boolean isSuper, boolean canLogin, @Nullable String creator)
        {
            existingRoles.add(role);
            if (isSuper)
                superusers.add(role);
            if (canLogin)
                loginRoles.add(role);
            if (creator != null && permissions.containsKey(creator))
                permissions.get(creator).grantAll(RoleResource.role(role));
        }

        void applyDropRole(String role)
        {
            existingRoles.remove(role);
            superusers.remove(role);
            loginRoles.remove(role);
            roles.removeRole(role);
            permissions.get(role).clear();
            RoleResource res = RoleResource.role(role);
            for (PermissionsModel pm : permissions.values())
                pm.removeResource(res);
        }

        boolean shouldNotAudit(String caller, @Nullable String executedAs)
        {
            if (excludedUsers.contains(caller) || (executedAs != null && excludedUsers.contains(executedAs)))
                return true;
            if (includedUsers.isEmpty() || includedUsers.contains(caller))
                return false;
            return executedAs == null || !includedUsers.contains(executedAs);
        }

        @Override
        public String toString()
        {
            return "proxySuperuserEnabled=" + proxySuperuserEnabled + ", roles=" + roles.graph + ", grants=" + permissions;
        }
    }

    private static class RoleGraphModel
    {
        private final Map<String, Set<String>> graph = new HashMap<>();

        boolean isLegalGrant(String grantee, String role)
        {
            // Reject grants that would create a circular dependency in the role graph
            return doesNotInherit(grantee, role) && doesNotInherit(role, grantee);
        }

        boolean isLegalRevoke(String grantee, String role)
        {
            // Cassandra treats revoking a role from itself (e.g. REVOKE r FROM r) as a no-op
            return role.equals(grantee)
                   || graph.getOrDefault(grantee, Collections.emptySet()).contains(role);
        }

        void applyGrant(String grantee, String role)
        {
            graph.computeIfAbsent(grantee, k -> new HashSet<>()).add(role);
        }

        void applyRevoke(String grantee, String role)
        {
            graph.computeIfAbsent(grantee, k -> new HashSet<>()).remove(role);
        }

        void removeRole(String role)
        {
            graph.remove(role);
            for (Set<String> parents : graph.values())
                parents.remove(role);
        }

        private boolean doesNotInherit(String role, String other)
        {
            return !expectedInheritedRoles(role).contains(RoleResource.role(other));
        }

        Set<RoleResource> expectedInheritedRoles(String user)
        {
            Set<RoleResource> reachable = new HashSet<>();
            reachable.add(RoleResource.role(user));
            Queue<String> queue = new ArrayDeque<>();
            queue.add(user);

            while (!queue.isEmpty())
            {
                String curr = queue.poll();
                for (String parent : graph.getOrDefault(curr, Collections.emptySet()))
                {
                    if (reachable.add(RoleResource.role(parent)))
                        queue.add(parent);
                }
            }
            return reachable;
        }

        Set<RoleResource> expectedDirectRoles(String user)
        {
            Set<RoleResource> direct = new HashSet<>();
            direct.add(RoleResource.role(user));

            for (String parent : graph.getOrDefault(user, Collections.emptySet()))
                direct.add(RoleResource.role(parent));
            return direct;
        }
    }

    private static class PermissionsModel
    {
        private final Map<IResource, Set<Permission>> directGrants = new HashMap<>();
        // TODO: CassandraAuthorizer.revoke unconditionally removes the (resource, role) entry from
        // resource_role_permissons_index even on partial revoke, so DROP ROLE's revokeAllOn skips
        // any role whose reverse-index entry was removed by an earlier partial revoke.
        private final Set<IResource> indexedResources = new HashSet<>();

        boolean hasDirectGrant(Permission perm, IResource res)
        {
            return directGrants.getOrDefault(res, Collections.emptySet()).contains(perm);
        }

        void grant(Permission perm, IResource res)
        {
            if (directGrants.computeIfAbsent(res, k -> new HashSet<>()).add(perm))
                indexedResources.add(res);
        }

        void revoke(Permission perm, IResource res)
        {
            Set<Permission> perms = directGrants.get(res);
            if (perms != null && perms.remove(perm))
                indexedResources.remove(res);
        }

        void grantAll(IResource res)
        {
            if (directGrants.computeIfAbsent(res, k -> new HashSet<>()).addAll(Sets.difference(res.applicablePermissions(), Permission.EXPLICIT_GRANT_ONLY)))
                indexedResources.add(res);
        }

        void revokeAll(IResource res)
        {
            Set<Permission> perms = directGrants.get(res);
            if (perms != null && perms.removeAll(res.applicablePermissions()))
                indexedResources.remove(res);
        }

        void clear()
        {
            directGrants.clear();
            indexedResources.clear();
        }

        void removeResource(IResource res)
        {
            if (indexedResources.remove(res))
                directGrants.remove(res);
        }

        Set<Permission> expectedPermissions(IResource res)
        {
            return effectivePermissions(res, r -> directGrants.getOrDefault(r, Collections.emptySet()));
        }

        @Override
        public String toString()
        {
            return directGrants.toString();
        }
    }
}
