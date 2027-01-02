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

package org.apache.cassandra.distributed.test;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.RuntimeType;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.junit.Test;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.net.Verb;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.assertj.core.api.Assertions.assertThat;

public class CoordinatorLocalReadOrderTest extends TestBaseImpl
{
    @Test
    public void remoteRequestsOfEveryPartitionSentBeforeLocalReads() throws Throwable
    {
        // Without dynamic snitch node 1 sorts itself first, so it serves each partition's data read locally
        try (Cluster cluster = init(Cluster.build(3)
                                           .withInstanceInitializer(LocalDataRead::install)
                                           .withConfig(c -> c.set("dynamic_snitch", false))
                                           .start(), 3))
        {
            cluster.schemaChange("CREATE TABLE " + KEYSPACE + ".tbl (k int PRIMARY KEY, v int) WITH speculative_retry = 'NONE'");
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (k, v) VALUES (1, 1)", ConsistencyLevel.ALL);
            cluster.coordinator(1).execute("INSERT INTO " + KEYSPACE + ".tbl (k, v) VALUES (2, 2)", ConsistencyLevel.ALL);

            List<Long> remoteRequestsSentAt = new CopyOnWriteArrayList<>();
            cluster.filters().outbound().verbs(Verb.READ_REQ.id).from(1).messagesMatching((from, to, message) -> {
                remoteRequestsSentAt.add(System.nanoTime());
                return false;
            }).drop();

            cluster.coordinator(1).execute("SELECT v FROM " + KEYSPACE + ".tbl WHERE k IN (1, 2)", ConsistencyLevel.QUORUM);

            long firstLocalReadAt = cluster.get(1).callOnInstance(() -> LocalDataRead.firstStartedAt.get());
            assertThat(firstLocalReadAt).as("node 1 read its own data").isNotZero();
            assertThat(remoteRequestsSentAt).as("one digest request per partition").hasSize(2);
            assertThat(remoteRequestsSentAt).as("every remote request sent before the first local read")
                                            .allMatch(sentAt -> sentAt < firstLocalReadAt);
        }
    }

    public static class LocalDataRead
    {
        static final AtomicLong firstStartedAt = new AtomicLong();

        static void install(ClassLoader cl, int node)
        {
            if (node != 1)
                return;

            new ByteBuddy().rebase(ReadCommand.class)
                           .method(named("executeLocally").and(takesArguments(2)))
                           .intercept(MethodDelegation.to(LocalDataRead.class))
                           .make()
                           .load(cl, ClassLoadingStrategy.Default.INJECTION);
        }

        @RuntimeType
        public static Object executeLocally(@This ReadCommand command, @SuperCall Callable<?> zuper) throws Exception
        {
            if (KEYSPACE.equals(command.metadata().keyspace) && !command.isDigestQuery())
                firstStartedAt.compareAndSet(0, System.nanoTime());
            return zuper.call();
        }
    }
}
