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

package org.apache.cassandra.distributed.test.gossip;

import java.net.InetAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.shared.ClusterUtils.addInstance;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitGossipStatus;
import static org.apache.cassandra.distributed.shared.ClusterUtils.stopUnchecked;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * When a newer node takes over all the vnode tokens of an older node, the older node must be removed:
 * its row in system.peers_v2 and system.peers must go away, and it must leave token metadata and gossip.
 */
public class VnodeOldOwnerRemovedTest extends TestBaseImpl
{
    private static final int OLD_OWNER = 3;

    @Test
    public void oldOwnerOfAllVnodeTokensIsRemoved() throws Throwable
    {
        oldOwnerIsRemoved(8);
    }

    @Test
    public void oldOwnerOfSingleTokenIsRemoved() throws Throwable
    {
        oldOwnerIsRemoved(1);
    }

    private void oldOwnerIsRemoved(int numTokens) throws Throwable
    {
        TokenSupplier even = TokenSupplier.evenlyDistributedTokens(3, numTokens);
        try (Cluster cluster = Cluster.build(3)
                                      .withTokenCount(numTokens)
                                      .withConfig(c -> c.with(Feature.GOSSIP, Feature.NETWORK))
                                      .withTokenSupplier(new TokenSupplier()
                                      {
                                          public Collection<String> tokens(int node)
                                          {
                                              return even.tokens(node == 4 ? OLD_OWNER : node);
                                          }
                                      })
                                      .start())
        {
            IInvokableInstance oldOwner = cluster.get(OLD_OWNER);
            InetAddress oldAddress = oldOwner.broadcastAddress().getAddress();

            // graceful shutdown of node 3
            stopUnchecked(oldOwner);

            // node 4 has exactly node 3's tokens, no replace_address, and joins as NORMAL without bootstrap
            IInvokableInstance newOwner = addInstance(cluster, oldOwner.config(), c -> c.set("auto_bootstrap", false));
            newOwner.startup();

            for (int i = 1; i <= 2; i++)
                awaitGossipStatus(cluster.get(i), newOwner, "NORMAL");

            List<String> problems = new ArrayList<>();
            for (int i = 1; i <= 2; i++)
            {
                IInvokableInstance node = cluster.get(i);
                String peersV2 = Arrays.deepToString(node.executeInternal("SELECT peer, peer_port, tokens FROM system.peers_v2"));
                String peers = Arrays.deepToString(node.executeInternal("SELECT peer, tokens FROM system.peers"));
                String oldIp = oldAddress.getHostAddress();
                boolean inPeersV2 = node.executeInternal("SELECT peer FROM system.peers_v2 WHERE peer = ?", oldAddress).length > 0;
                boolean inPeers = node.executeInternal("SELECT peer FROM system.peers WHERE peer = ?", oldAddress).length > 0;
                String ip = oldIp;
                boolean inMetadata = node.callOnInstance(() -> {
                    try
                    {
                        org.apache.cassandra.locator.InetAddressAndPort ep = org.apache.cassandra.locator.InetAddressAndPort.getByName(ip);
                        return org.apache.cassandra.service.StorageService.instance.getTokenMetadata().isMember(ep);
                    }
                    catch (Exception e) { throw new RuntimeException(e); }
                });
                boolean inGossip = node.callOnInstance(() -> {
                    try
                    {
                        org.apache.cassandra.locator.InetAddressAndPort ep = org.apache.cassandra.locator.InetAddressAndPort.getByName(ip);
                        return org.apache.cassandra.gms.Gossiper.instance.getEndpointStateForEndpoint(ep) != null;
                    }
                    catch (Exception e) { throw new RuntimeException(e); }
                });
                System.out.println("OBSERVED tokens=" + numTokens + " node" + i + " old owner " + oldIp + ": peers_v2 row=" + inPeersV2 + " peers row=" + inPeers
                                   + " tokenMetadata member=" + inMetadata + " gossip state=" + inGossip);
                System.out.println("OBSERVED tokens=" + numTokens + " node" + i + " peers_v2 rows: " + peersV2);
                System.out.println("OBSERVED tokens=" + numTokens + " node" + i + " peers rows: " + peers);
                if (inPeersV2 || inPeers)
                    problems.add("node" + i + " still has " + oldIp + " in system.peers_v2=" + inPeersV2 + " system.peers=" + inPeers
                                 + "; peers_v2 rows: " + peersV2 + "; peers rows: " + peers
                                 + "; tokenMetadata member=" + inMetadata + "; gossip state present=" + inGossip);
            }
            if (!problems.isEmpty())
                fail("Old owner " + oldAddress + " should have been removed after node 4 took all its tokens: " + problems);
            assertTrue(problems.isEmpty());
        }
    }
}
