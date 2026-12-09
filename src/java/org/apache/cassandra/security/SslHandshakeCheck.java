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
package org.apache.cassandra.security;

import java.nio.ByteBuffer;

import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLEngineResult.HandshakeStatus;
import javax.net.ssl.SSLException;

import io.netty.buffer.ByteBufAllocator;
import io.netty.handler.ssl.SslContext;
import io.netty.util.ReferenceCountUtil;

/**
 * Runs a TLS handshake between two engines entirely in memory, to check a configuration without any network I/O.
 */
public final class SslHandshakeCheck
{
    private static final int MAX_ROUNDS = 100;

    private SslHandshakeCheck()
    {
    }

    /**
     * Handshakes an engine from each context, then releases the contexts.
     *
     * @param description what the handshake checks, for the error message
     * @throws SSLException if the handshake fails
     */
    public static void check(String description, SslContext client, SslContext server) throws SSLException
    {
        SSLEngine clientEngine = null;
        SSLEngine serverEngine = null;
        try
        {
            clientEngine = client.newEngine(ByteBufAllocator.DEFAULT);
            serverEngine = server.newEngine(ByteBufAllocator.DEFAULT);
            handshake(clientEngine, serverEngine);
        }
        catch (SSLException | RuntimeException e)
        {
            throw new SSLException("TLS handshake check of the " + description + " failed: " + e.getMessage(), e);
        }
        finally
        {
            ReferenceCountUtil.release(clientEngine);
            ReferenceCountUtil.release(serverEngine);
            ReferenceCountUtil.release(client);
            ReferenceCountUtil.release(server);
        }
    }

    static void handshake(SSLEngine client, SSLEngine server) throws SSLException
    {
        client.setUseClientMode(true);
        server.setUseClientMode(false);

        int packetSize = Math.max(client.getSession().getPacketBufferSize(), server.getSession().getPacketBufferSize());
        int appSize = Math.max(client.getSession().getApplicationBufferSize(), server.getSession().getApplicationBufferSize());
        ByteBuffer clientToServer = ByteBuffer.allocate(packetSize);
        ByteBuffer serverToClient = ByteBuffer.allocate(packetSize);
        ByteBuffer clientApp = ByteBuffer.allocate(appSize);
        ByteBuffer serverApp = ByteBuffer.allocate(appSize);
        ByteBuffer empty = ByteBuffer.allocate(0);

        try
        {
            client.beginHandshake();
            server.beginHandshake();
            for (int i = 0; i < MAX_ROUNDS; i++)
            {
                if (isDone(client) && isDone(server))
                    return;

                step(client, empty, clientToServer, serverToClient, clientApp);
                step(server, empty, serverToClient, clientToServer, serverApp);
            }
            throw new SSLException("handshake did not complete");
        }
        finally
        {
            client.closeOutbound();
            server.closeOutbound();
        }
    }

    private static boolean isDone(SSLEngine engine)
    {
        HandshakeStatus status = engine.getHandshakeStatus();
        return status == HandshakeStatus.NOT_HANDSHAKING || status == HandshakeStatus.FINISHED;
    }

    private static void step(SSLEngine engine, ByteBuffer empty, ByteBuffer out, ByteBuffer in, ByteBuffer app) throws SSLException
    {
        runDelegatedTasks(engine);
        engine.wrap(empty, out);
        runDelegatedTasks(engine);
        in.flip();
        engine.unwrap(in, app);
        in.compact();
        runDelegatedTasks(engine);
    }

    private static void runDelegatedTasks(SSLEngine engine)
    {
        Runnable task;
        while ((task = engine.getDelegatedTask()) != null)
            task.run();
    }
}
