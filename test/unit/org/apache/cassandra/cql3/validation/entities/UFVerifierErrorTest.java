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
package org.apache.cassandra.cql3.validation.entities;

import org.jboss.byteman.contrib.bmunit.BMRule;
import org.jboss.byteman.contrib.bmunit.BMUnitRunner;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.exceptions.InvalidRequestException;

@RunWith(BMUnitRunner.class)
public class UFVerifierErrorTest extends CQLTester
{
    @Test
    @BMRule(name = "fail the bytecode verifier",
            targetClass = "org.apache.cassandra.cql3.functions.UDFByteCodeVerifier",
            targetMethod = "verify(String, byte[], String, String)",
            action = "throw new IllegalStateException(\"verifier bug\")")
    public void testUnexpectedVerifierError() throws Throwable
    {
        assertInvalidThrowMessage("Internal error while verifying function '" + KEYSPACE + ".f': " +
                                  "java.lang.IllegalStateException: verifier bug",
                                  InvalidRequestException.class,
                                  "CREATE FUNCTION " + KEYSPACE + ".f(v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return v;'");
    }
}
