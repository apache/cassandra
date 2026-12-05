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

import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.commons.lang3.StringUtils;
import org.mindrot.jbcrypt.BCrypt;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;

import static org.apache.cassandra.auth.PasswordDefaultRoleInitializer.DEFAULT_SUPERUSER_NAME;
import static org.apache.cassandra.config.CassandraRelevantProperties.AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST;

public class AuthUtils
{
    static final ConsistencyLevel DEFAULT_SUPERUSER_CONSISTENCY_LEVEL = ConsistencyLevel.QUORUM;

    /**
     * A complete jBCrypt hash: the {@code $2$} or {@code $2a$} version prefix, a zero padded two digit cost,
     * then 53 characters of bcrypt base64 holding the 22 character salt and the 31 character digest.
     * Those are exactly the shapes {@link BCrypt#hashpw(String, String)} emits and accepts.
     */
    private static final Pattern BCRYPT_HASH_PATTERN = Pattern.compile("\\$2a?\\$(\\d\\d)\\$[./A-Za-z0-9]{53}");

    /** Cost bounds enforced by jBCrypt itself, outside of which hashing throws. */
    private static final int MIN_BCRYPT_COST = 4;
    private static final int MAX_BCRYPT_COST = 30;

    private AuthUtils() {}

    public static String hashpw(String password)
    {
        return BCrypt.hashpw(password, PasswordSaltSupplier.get());
    }

    /**
     * Whether the given value is a complete, well formed jBCrypt hash, i.e. one that
     * {@link BCrypt#checkpw(String, String)} can actually verify a password against.
     * <p>
     * The check is purely structural. It deliberately does not hash anything: a trial {@code checkpw} call only
     * parses the version, cost and salt prefix, so it accepts values carrying no digest at all, a truncated
     * digest or trailing junk. Such a value is stored as the role's salted hash and silently makes every
     * subsequent login attempt for that role fail. Hashing also lets a caller supplied cost of up to 2^30
     * rounds burn CPU on the coordinator during validation.
     *
     * @param hash the candidate hash, {@code null} is rejected
     */
    public static boolean isValidBcryptHash(String hash)
    {
        if (hash == null)
            return false;

        Matcher matcher = BCRYPT_HASH_PATTERN.matcher(hash);
        if (!matcher.matches())
            return false;

        int cost = Integer.parseInt(matcher.group(1));
        return cost >= MIN_BCRYPT_COST && cost <= MAX_BCRYPT_COST;
    }

    /**
     * The bcrypt cost (log2 rounds) encoded in a structurally valid hash.
     *
     * @param hash a value for which {@link #isValidBcryptHash(String)} is true
     * @return the cost, or {@code -1} if the value is not a parseable bcrypt hash
     */
    public static int bcryptCost(String hash)
    {
        if (hash == null)
            return -1;
        Matcher matcher = BCRYPT_HASH_PATTERN.matcher(hash);
        return matcher.matches() ? Integer.parseInt(matcher.group(1)) : -1;
    }

    /**
     * The maximum bcrypt cost accepted for a client-supplied {@code HASHED PASSWORD}, from
     * {@link org.apache.cassandra.config.CassandraRelevantProperties#AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST}
     * (default 10), clamped to the jBCrypt range [{@value #MIN_BCRYPT_COST}, {@value #MAX_BCRYPT_COST}].
     * <p>
     * The cost of a client-supplied hash is attacker controlled and drives the CPU of every subsequent login
     * verification for that role, so excessively expensive hashes are rejected up front.
     */
    public static int maxHashedPasswordCost()
    {
        int configured = AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST.getInt();
        return Math.max(MIN_BCRYPT_COST, Math.min(MAX_BCRYPT_COST, configured));
    }

    /**
     * Escapes a value for safe interpolation into a single-quoted CQL string literal by doubling any
     * single quotes it contains (e.g. {@code o'brien} becomes {@code o''brien}). Used when building auth
     * DDL/DML from role, identity and resource names via {@link String#format}.
     *
     * @param name the raw value to escape; {@code null} is returned unchanged
     * @return the value with every {@code '} doubled
     */
    public static String escapeCqlLiteral(String name)
    {
        return StringUtils.replace(name, "'", "''");
    }

    /** Allows selective overriding of the consistency level for specific roles. */
    public static ConsistencyLevel consistencyForRoleWrite(String role)
    {
        return defaultRoleName().equals(role) ? DEFAULT_SUPERUSER_CONSISTENCY_LEVEL : CassandraAuthorizer.authWriteConsistencyLevel();
    }

    public static ConsistencyLevel consistencyForRoleRead(String role)
    {
        return defaultRoleName().equals(role) ? DEFAULT_SUPERUSER_CONSISTENCY_LEVEL : CassandraAuthorizer.authReadConsistencyLevel();
    }

    private static String defaultRoleName()
    {
        IRoleManager roleManager = DatabaseDescriptor.getRoleManager();
        IDefaultRoleInitializer initializer = roleManager != null
                                              ? roleManager.defaultRoleInitializer()
                                              : DatabaseDescriptor.getDefaultRoleInitializer();
        return initializer != null ? initializer.defaultRoleName() : DEFAULT_SUPERUSER_NAME;
    }
}
