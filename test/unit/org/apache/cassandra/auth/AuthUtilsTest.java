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

import org.junit.Test;
import org.mindrot.jbcrypt.BCrypt;

import static org.apache.cassandra.config.CassandraRelevantProperties.AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for the pure helpers in {@link AuthUtils}
 */
public class AuthUtilsTest
{
    @Test
    public void escapeCqlLiteralLeavesValuesWithoutQuotesUnchanged()
    {
        assertThat(AuthUtils.escapeCqlLiteral("cassandra")).isEqualTo("cassandra");
        assertThat(AuthUtils.escapeCqlLiteral("")).isEqualTo("");
        assertThat(AuthUtils.escapeCqlLiteral("role_with-various.chars")).isEqualTo("role_with-various.chars");
    }

    @Test
    public void escapeCqlLiteralDoublesSingleQuotes()
    {
        assertThat(AuthUtils.escapeCqlLiteral("o'brien")).isEqualTo("o''brien");
    }

    @Test
    public void escapeCqlLiteralDoublesEveryQuote()
    {
        assertThat(AuthUtils.escapeCqlLiteral("'")).isEqualTo("''");
        assertThat(AuthUtils.escapeCqlLiteral("''")).isEqualTo("''''");
        assertThat(AuthUtils.escapeCqlLiteral("a'b'c")).isEqualTo("a''b''c");
        assertThat(AuthUtils.escapeCqlLiteral("'lead")).isEqualTo("''lead");
        assertThat(AuthUtils.escapeCqlLiteral("trail'")).isEqualTo("trail''");
    }

    @Test
    public void escapeCqlLiteralNeutralisesInjectionAttempt()
    {
        String malicious = "x'; DROP KEYSPACE system_auth; --";
        assertThat(AuthUtils.escapeCqlLiteral(malicious)).isEqualTo("x''; DROP KEYSPACE system_auth; --");
    }

    @Test
    public void escapeCqlLiteralReturnsNullUnchanged()
    {
        assertThat(AuthUtils.escapeCqlLiteral(null)).isNull();
    }

    @Test
    public void hashpwProducesVerifiableBcryptHash()
    {
        String hash = AuthUtils.hashpw("cassandra");
        assertThat(hash).startsWith("$2a$");
        assertThat(BCrypt.checkpw("cassandra", hash)).isTrue();
        assertThat(BCrypt.checkpw("wrong", hash)).isFalse();
    }

    @Test
    public void hashpwIsSaltedSoRepeatedHashesDiffer()
    {
        assertThat(AuthUtils.hashpw("cassandra")).isNotEqualTo(AuthUtils.hashpw("cassandra"));
    }

    @Test
    public void isValidBcryptHashAcceptsHashesJbcryptProduces()
    {
        assertThat(AuthUtils.isValidBcryptHash(AuthUtils.hashpw("cassandra"))).isTrue();
        assertThat(AuthUtils.isValidBcryptHash(BCrypt.hashpw("cassandra", BCrypt.gensalt(4)))).isTrue();
        assertThat(AuthUtils.isValidBcryptHash(BCrypt.hashpw("cassandra", BCrypt.gensalt(10)))).isTrue();
        // the $2$ (no minor version) form jBCrypt still verifies
        assertThat(AuthUtils.isValidBcryptHash(BCrypt.hashpw("cassandra", "$2$04$JSJEMFm6GeaW9XxT5JIheu"))).isTrue();
    }

    @Test
    public void isValidBcryptHashRejectsHashesWithoutVerifiableDigest()
    {
        String hash = BCrypt.hashpw("cassandra", BCrypt.gensalt(4));

        // the version/cost/salt prefix alone parses as a salt, so BCrypt.checkpw does not throw on any of these,
        // but no password can ever be verified against them
        assertThat(AuthUtils.isValidBcryptHash(hash.substring(0, 29))).isFalse();
        assertThat(AuthUtils.isValidBcryptHash(hash.substring(0, hash.length() - 1))).isFalse();
        assertThat(AuthUtils.isValidBcryptHash(hash + 'x')).isFalse();
        assertThat(AuthUtils.isValidBcryptHash(hash.substring(0, 29) + "not+valid+base64+not+valid+base64+not+valid+base6")).isFalse();
    }

    @Test
    public void isValidBcryptHashRejectsMalformedValues()
    {
        String digest = BCrypt.hashpw("cassandra", BCrypt.gensalt(4)).substring(7);

        assertThat(AuthUtils.isValidBcryptHash(null)).isFalse();
        assertThat(AuthUtils.isValidBcryptHash("")).isFalse();
        assertThat(AuthUtils.isValidBcryptHash("invalid_hash")).isFalse();
        // versions jBCrypt cannot verify
        assertThat(AuthUtils.isValidBcryptHash("$2b$04$" + digest)).isFalse();
        assertThat(AuthUtils.isValidBcryptHash("$2y$04$" + digest)).isFalse();
        // costs outside the range jBCrypt supports, and an unpadded one
        assertThat(AuthUtils.isValidBcryptHash("$2a$03$" + digest)).isFalse();
        assertThat(AuthUtils.isValidBcryptHash("$2a$31$" + digest)).isFalse();
        assertThat(AuthUtils.isValidBcryptHash("$2a$4$" + digest)).isFalse();
        assertThat(AuthUtils.isValidBcryptHash("$2a$xx$" + digest)).isFalse();
    }

    @Test
    public void bcryptCostReturnsEncodedCostOrMinusOne()
    {
        assertThat(AuthUtils.bcryptCost(bcryptHashWithCost(4))).isEqualTo(4);
        assertThat(AuthUtils.bcryptCost(bcryptHashWithCost(10))).isEqualTo(10);
        assertThat(AuthUtils.bcryptCost(bcryptHashWithCost(30))).isEqualTo(30);
        assertThat(AuthUtils.bcryptCost(BCrypt.hashpw("cassandra", BCrypt.gensalt(6)))).isEqualTo(6);
        // not a parseable bcrypt hash
        assertThat(AuthUtils.bcryptCost(null)).isEqualTo(-1);
        assertThat(AuthUtils.bcryptCost("invalid_hash")).isEqualTo(-1);
    }

    @Test
    public void maxHashedPasswordCostDefaultsTo10AndIsConfigurableAndClamped()
    {
        try
        {
            AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
            assertThat(AuthUtils.maxHashedPasswordCost()).isEqualTo(10); // default

            AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST.setString("12");
            assertThat(AuthUtils.maxHashedPasswordCost()).isEqualTo(12);

            // clamped to the jBCrypt range [4, 30]
            AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST.setString("2");
            assertThat(AuthUtils.maxHashedPasswordCost()).isEqualTo(4);
            AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST.setString("40");
            assertThat(AuthUtils.maxHashedPasswordCost()).isEqualTo(30);
        }
        finally
        {
            AUTH_BCRYPT_MAX_HASHED_PASSWORD_COST.clearValue(); // checkstyle: suppress nearby 'clearValueSystemPropertyUsage'
        }
    }

    /** A structurally valid bcrypt hash string with the given cost (digest content is irrelevant to parsing). */
    static String bcryptHashWithCost(int cost)
    {
        StringBuilder digest = new StringBuilder(53);
        for (int i = 0; i < 53; i++)
            digest.append((char) ('a' + (i % 26)));
        return String.format("$2a$%02d$%s", cost, digest);
    }
}
