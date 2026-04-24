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

package org.apache.cassandra.distributed.test.log;

import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.schema.SystemDistributedKeyspace;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class DistributedSystemKeyspaceEvolutionTest extends TestBaseImpl
{
    // A restart that replays the metadata log from epoch 1 re-executes Initialize on the new binary. Initialize stores
    // only its base state, so the replayed execute() finds system_distributed missing from it and adds the current
    // definition, including tables added in a newer generation. This test passes and documents the restart path that works.
    @Test
    public void newTablesAreAddedWhenLogReplaysFromStart() throws Exception
    {
        restartOnNewerGeneration();
    }

    private static void restartOnNewerGeneration() throws Exception
    {
        AtomicInteger starts = new AtomicInteger();
        try (Cluster cluster = init(Cluster.build(1)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .withInstanceInitializer((loader, node) -> {
                                               // Only the first start runs with the gen 8 definition of system_distributed.
                                               if (starts.incrementAndGet() == 1)
                                                   Gen8Schema.install(loader);
                                           })
                                           .start()))
        {
            IInvokableInstance node = cluster.get(1);
            boolean presentBefore = node.callOnInstance(DistributedSystemKeyspaceEvolutionTest::gen9TablesExist);
            assertFalse("Precondition: the first start should initialize system_distributed without the gen 9 table", presentBefore);

            node.shutdown().get();
            node.startup();

            boolean presentAfter = node.callOnInstance(DistributedSystemKeyspaceEvolutionTest::gen9TablesExist);
            assertTrue("After a restart on the gen 9 binary via log replay, index_build_status is still missing", presentAfter);
        }
    }

    static boolean gen9TablesExist()
    {
        return Schema.instance.getTableMetadata(SchemaConstants.DISTRIBUTED_KEYSPACE_NAME, SystemDistributedKeyspace.INDEX_BUILD_STATUS) != null;
    }

    public static class Gen8Schema
    {
        @SuppressWarnings("resource")
        static void install(ClassLoader loader)
        {
            new ByteBuddy().rebase(SystemDistributedKeyspace.class)
                           .method(named("metadata")).intercept(MethodDelegation.to(Gen8Schema.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static KeyspaceMetadata metadata(@SuperCall Callable<KeyspaceMetadata> zuper) throws Exception
        {
            KeyspaceMetadata metadata = zuper.call();
            return metadata.withSwapped(metadata.tables.without(SystemDistributedKeyspace.INDEX_BUILD_STATUS));
        }
    }
}
