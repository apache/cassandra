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

import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mindrot.jbcrypt.BCrypt.gensalt;
import static org.mindrot.jbcrypt.BCrypt.hashpw;

/**
 * Consolidated end-to-end regression tests for the HASHED PASSWORD hardening.
 * <p>
 * Each test connects over the native protocol (CQLTester) and asserts the fixed behaviour. On the vulnerable
 * code the same inputs would instead be accepted, so these tests fail on unfixed builds.
 * <ul>
 *   <li>{@link #malformedHashedPasswordIsRejected()} covers the silent-lockout issue: a structurally invalid
 *       bcrypt hash (salt only, truncated, trailing junk, non-base64 digest) used to pass
 *       {@code RoleOptions.validate()} (which only ran {@code BCrypt.checkpw("dummy", value)}), got stored as
 *       the role's salted_hash and permanently prevented that role from logging in.</li>
 *   <li>{@link #highCostHashedPasswordIsRejectedAtPrepareWithoutCreatePermission()} covers the CPU DoS: the
 *       PREPARE path runs {@code validate()} but not {@code authorize()}, so any authenticated user (even
 *       without CREATE permission) could PREPARE a CREATE ROLE carrying a high-cost hash and make the
 *       coordinator run an expensive bcrypt computation. After the fix validation is a cheap structural check
 *       and rejects the value immediately.</li>
 * </ul>
 */
public class HashedPasswordSecurityRegressionTest extends CQLTester
{
    private static final String PASSWORD = "secret";

    @BeforeClass
    public static void setUpAuth()
    {
        CassandraRoleManager.updatePasswordUpdateMinInterval(0);
        DatabaseDescriptor.setPermissionsValidity(0);
        DatabaseDescriptor.setRolesValidity(0);
        DatabaseDescriptor.setCredentialsValidity(0);
        requireAuthentication();
        requireNetwork();
    }

    @Test
    public void malformedHashedPasswordIsRejected() throws Throwable
    {
        useSuperUser();

        String good = hashpw(PASSWORD, gensalt(4));
        String prefix = good.substring(0, 29); // $2a$04$ + 22 char salt, no digest

        // Every structurally invalid hash must be rejected up front, before it can be stored and lock the role out.
        assertInvalidMessage("Invalid hashed password value",
                             "CREATE ROLE r_salt_only WITH LOGIN = true AND HASHED PASSWORD = '" + prefix + '\'');
        assertInvalidMessage("Invalid hashed password value",
                             "CREATE ROLE r_truncated WITH LOGIN = true AND HASHED PASSWORD = '" + good.substring(0, 59) + '\'');
        assertInvalidMessage("Invalid hashed password value",
                             "CREATE ROLE r_trailing_junk WITH LOGIN = true AND HASHED PASSWORD = '" + good + "x'");
        assertInvalidMessage("Invalid hashed password value",
                             "CREATE ROLE r_non_base64 WITH LOGIN = true AND HASHED PASSWORD = '" + prefix + "!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!'");

        // A well-formed hash is accepted and the role can actually log in with the matching password.
        executeNet("CREATE ROLE r_good WITH LOGIN = true AND HASHED PASSWORD = '" + good + '\'');
        useUser("r_good", PASSWORD);
        executeNet("SELECT key FROM system.local");
    }

    @Test
    public void highCostHashedPasswordIsRejectedAtPrepareWithoutCreatePermission()
    {
        // A plain user with no CREATE ROLE permission.
        useSuperUser();
        executeNet("CREATE ROLE plain_user WITH LOGIN = true AND PASSWORD = 'plain_password'");

        useUser("plain_user", "plain_password");

        // A salt-only value ($2a$<cost>$<22 char salt>) is what the old checkpw("dummy", value) would hash with
        // 2^cost rounds. The fix rejects it structurally, so PREPARE fails fast with a validation error rather
        // than an authorization error (proving PREPARE does not authorize) and without burning CPU.
        String saltOnly = gensalt(30);
        String cql = "CREATE ROLE attacker_role WITH LOGIN = true AND HASHED PASSWORD = '" + saltOnly + '\'';
        
        assertThatThrownBy(() -> sessionNet().prepare(cql))
            .isInstanceOf(InvalidQueryException.class)
            .hasMessageContaining("Invalid hashed password value");
    }
}
