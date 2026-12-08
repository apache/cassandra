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

package org.apache.cassandra.tcm.sequences;

import java.util.ArrayList;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;

import static org.apache.cassandra.db.ConsistencyLevel.ALL;
import static org.apache.cassandra.db.ConsistencyLevel.EACH_QUORUM;
import static org.apache.cassandra.db.ConsistencyLevel.LOCAL_QUORUM;
import static org.apache.cassandra.db.ConsistencyLevel.NODE_LOCAL;
import static org.apache.cassandra.db.ConsistencyLevel.ONE;
import static org.apache.cassandra.db.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.db.ConsistencyLevel.SERIAL;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ProgressBarrierRelaxationTest
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void defaultWeakerThanMinDoesNotRelaxBelowMin()
    {
        // Only NODE_LOCAL (zero acknowledgements) would succeed. Previously the barrier relaxed
        // QUORUM -> LOCAL_QUORUM -> ONE -> NODE_LOCAL and passed, because EACH_QUORUM was never visited.
        List<ConsistencyLevel> attempted = new ArrayList<>();
        boolean passed = ProgressBarrier.awaitWithRelaxation(QUORUM, EACH_QUORUM, cl -> { attempted.add(cl); return cl == NODE_LOCAL; });

        assertThat(passed).isFalse();
        assertThat(attempted).containsExactly(EACH_QUORUM);
    }

    @Test
    public void minAllWithDefaultEachQuorumDoesNotRelaxToNone()
    {
        List<ConsistencyLevel> attempted = new ArrayList<>();
        boolean passed = ProgressBarrier.awaitWithRelaxation(EACH_QUORUM, ALL, cl -> { attempted.add(cl); return cl == NODE_LOCAL; });

        assertThat(passed).isFalse();
        assertThat(attempted).containsExactly(ALL);
    }

    @Test
    public void defaultEqualToMinFailsWithoutRelaxing()
    {
        List<ConsistencyLevel> attempted = new ArrayList<>();
        boolean passed = ProgressBarrier.awaitWithRelaxation(EACH_QUORUM, EACH_QUORUM, cl -> { attempted.add(cl); return false; });

        assertThat(passed).isFalse();
        assertThat(attempted).containsExactly(EACH_QUORUM);
    }

    @Test
    public void relaxesDownToMinAndStops()
    {
        List<ConsistencyLevel> attempted = new ArrayList<>();
        boolean passed = ProgressBarrier.awaitWithRelaxation(ALL, ONE, cl -> { attempted.add(cl); return false; });

        assertThat(passed).isFalse();
        assertThat(attempted).containsExactly(ALL, EACH_QUORUM, QUORUM, LOCAL_QUORUM, ONE);
    }

    @Test
    public void succeedsAtFirstLevelThatIsSatisfied()
    {
        List<ConsistencyLevel> attempted = new ArrayList<>();
        boolean passed = ProgressBarrier.awaitWithRelaxation(ALL, ONE, cl -> { attempted.add(cl); return cl == QUORUM; });

        assertThat(passed).isTrue();
        assertThat(attempted).containsExactly(ALL, EACH_QUORUM, QUORUM);
    }

    @Test
    public void explicitNodeLocalMinIsStillHonoured()
    {
        List<ConsistencyLevel> attempted = new ArrayList<>();
        boolean passed = ProgressBarrier.awaitWithRelaxation(ONE, NODE_LOCAL, cl -> { attempted.add(cl); return cl == NODE_LOCAL; });

        assertThat(passed).isTrue();
        assertThat(attempted).containsExactly(ONE, NODE_LOCAL);
    }

    @Test
    public void ordering()
    {
        assertThat(ProgressBarrier.isStrongerThan(ALL, EACH_QUORUM)).isTrue();
        assertThat(ProgressBarrier.isStrongerThan(EACH_QUORUM, QUORUM)).isTrue();
        assertThat(ProgressBarrier.isStrongerThan(QUORUM, EACH_QUORUM)).isFalse();
        assertThat(ProgressBarrier.isStrongerThan(ONE, ONE)).isFalse();
        assertThat(ProgressBarrier.initialConsistencyLevel(QUORUM, EACH_QUORUM)).isEqualTo(EACH_QUORUM);
        assertThat(ProgressBarrier.initialConsistencyLevel(ALL, QUORUM)).isEqualTo(ALL);
    }

    @Test
    public void runtimeSetterRejectsUnsupportedLevel()
    {
        ConsistencyLevel before = DatabaseDescriptor.getProgressBarrierMinConsistencyLevel();
        assertThatThrownBy(() -> DatabaseDescriptor.setProgressBarrierMinConsistencyLevel(SERIAL))
            .isInstanceOf(IllegalArgumentException.class);
        assertThat(DatabaseDescriptor.getProgressBarrierMinConsistencyLevel()).isEqualTo(before);
    }
}
