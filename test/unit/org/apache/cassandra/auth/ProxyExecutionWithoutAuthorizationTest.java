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

import java.util.Collections;

import com.datastax.driver.core.SimpleStatement;
import com.datastax.driver.core.exceptions.UnauthorizedException;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Proxy execution on a node without authorization (the default AllowAll authenticator and authorizer).
 */
public class ProxyExecutionWithoutAuthorizationTest extends CQLTester
{
    @BeforeClass
    public static void setup()
    {
        requireNetwork();
    }

    @Test
    public void testProxyExecutionRequiresAuthorization()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        String select = "SELECT * FROM " + KEYSPACE + '.' + currentTable();

        // without a payload, requests work as usual
        executeNet(select);

        SimpleStatement proxied = new SimpleStatement(select);
        proxied.setOutgoingPayload(Collections.singletonMap("ProxyExecute", ByteBufferUtil.bytes("alice")));

        assertThatThrownBy(() -> sessionNet().execute(proxied))
            .isInstanceOf(UnauthorizedException.class)
            .hasMessageContaining("Proxy execution requires authorization to be enabled");
    }
}
