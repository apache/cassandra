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

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.security.SecurityThreadGroup;
import org.apache.cassandra.utils.ExecutorUtils;

/**
 * Holds the executor for Java UDFs apart from {@link JavaBasedUDFunction}, so that it can be shut down
 * without initializing {@link JavaBasedUDFunction} if no Java UDF was used.
 */
public final class JavaUDFExecutor
{
    private static UDFExecutorService executor;

    private JavaUDFExecutor()
    {
    }

    static synchronized ExecutorService get()
    {
        if (executor == null)
        {
            // use a JVM standard ExecutorService as ExecutorPlus references internal
            // classes, which triggers AccessControlException from the UDF sandbox
            executor = new UDFExecutorService(new NamedThreadFactory("UserDefinedFunctions",
                                                                     Thread.MIN_PRIORITY,
                                                                     UDFunction.udfClassLoader,
                                                                     new SecurityThreadGroup("UserDefinedFunctions", null, UDFunction::initializeThread)),
                                              "userfunction");
        }
        return executor;
    }

    public static synchronized void shutdownAndWait(long timeout, TimeUnit unit) throws InterruptedException, TimeoutException
    {
        if (executor != null)
            ExecutorUtils.shutdownAndWait(timeout, unit, executor);
    }
}
