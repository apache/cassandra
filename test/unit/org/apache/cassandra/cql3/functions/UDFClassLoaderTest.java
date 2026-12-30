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

package org.apache.cassandra.cql3.functions;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Checks the UDF class name filter when a class is loaded through the UDF class loader.
 */
public class UDFClassLoaderTest
{
    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testForNameThroughUdfLoader() throws Exception
    {
        ClassLoader loader = new JavaBasedUDFunction.EcjTargetClassLoader();
        assertEquals(String.class, Class.forName("java.lang.String", false, loader));
        for (String denied : new String[]{ "java.lang.Runtime", "java.io.File", "java.util.concurrent.Executors",
                                           "org.apache.cassandra.config.DatabaseDescriptor",
                                           "org.apache.cassandra.service.StorageService" })
        {
            assertThatThrownBy(() -> Class.forName(denied, false, loader)).isInstanceOf(ClassNotFoundException.class);
        }
    }
}
