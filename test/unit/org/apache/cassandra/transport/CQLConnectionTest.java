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

package org.apache.cassandra.transport;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.IntPredicate;
import java.util.function.LongConsumer;
import java.util.function.Predicate;

import com.google.common.base.Ticker;
import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.auth.AllowAllAuthenticator;
import org.apache.cassandra.auth.AllowAllAuthorizer;
import org.apache.cassandra.auth.AllowAllNetworkAuthorizer;
import org.apache.cassandra.concurrent.NamedThreadFactory;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.ExceptionCode;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.net.AbstractMessageHandler;
import org.apache.cassandra.net.BufferPoolAllocator;
import org.apache.cassandra.net.FrameDecoder;
import org.apache.cassandra.net.FrameDecoderCrc;
import org.apache.cassandra.net.FrameDecoderLZ4;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.net.FrameEncoderCrc;
import org.apache.cassandra.net.FrameEncoderLZ4;
import org.apache.cassandra.net.GlobalBufferPoolAllocator;
import org.apache.cassandra.net.ResourceLimits;
import org.apache.cassandra.net.proxy.InboundProxyHandler;
import org.apache.cassandra.service.NativeTransportService;
import org.apache.cassandra.transport.CQLMessageHandler.MessageConsumer;
import org.apache.cassandra.transport.ClientResourceLimits.Overload;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.transport.messages.OptionsMessage;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.transport.messages.StartupMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.NonBlockingRateLimiter;
import org.apache.cassandra.utils.memory.BufferPool;
import org.apache.cassandra.utils.memory.BufferPools;

import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufUtil;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;
import io.netty.channel.ChannelDuplexHandler;
import io.netty.channel.ChannelFuture;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelInitializer;
import io.netty.channel.ChannelOption;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPipeline;
import io.netty.channel.ChannelPromise;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.nio.NioIoHandler;
import io.netty.handler.codec.MessageToMessageDecoder;
import io.netty.handler.codec.MessageToMessageEncoder;

import static org.apache.cassandra.config.EncryptionOptions.TlsEncryptionPolicy.UNENCRYPTED;
import static org.apache.cassandra.io.util.FileUtils.ONE_MIB;
import static org.apache.cassandra.net.FramingTest.randomishBytes;
import static org.apache.cassandra.transport.Flusher.MAX_FRAMED_PAYLOAD_SIZE;
import static org.apache.cassandra.transport.PreV5Handlers.getConnectionVersion;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;
import static org.apache.cassandra.utils.concurrent.NonBlockingRateLimiter.NO_OP_LIMITER;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNotSame;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class CQLConnectionTest
{
    private static final Logger logger = LoggerFactory.getLogger(CQLConnectionTest.class);

    private static final int HELD_REQUEST_SIZE = 1000;

    private Random random;
    private InetAddress address;
    private int port;
    private BufferPoolAllocator alloc;

    @Before
    public void setup()
    {
        DatabaseDescriptor.toolInitialization();
        DatabaseDescriptor.setAuthenticator(new AllowAllAuthenticator());
        DatabaseDescriptor.setAuthorizer(new AllowAllAuthorizer());
        DatabaseDescriptor.setNetworkAuthorizer(new AllowAllNetworkAuthorizer());
        long seed = new SecureRandom().nextLong();
        logger.info("seed: {}", seed);
        random = new Random(seed);
        address = InetAddress.getLoopbackAddress();
        try
        {
            try (ServerSocket serverSocket = new ServerSocket(0))
            {
                port = serverSocket.getLocalPort();
            }
            Thread.sleep(250);
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
        alloc = GlobalBufferPoolAllocator.instance;
        // set connection-local queue size to 0 so that all capacity is allocated from reserves
        DatabaseDescriptor.setNativeTransportReceiveQueueCapacityInBytes(0);
        // set transport to max frame size possible
        DatabaseDescriptor.setNativeTransportMaxFrameSize(256 * (int) ONE_MIB);
    }

    @Test
    public void handleErrorDuringNegotiation() throws Throwable
    {
        int messageCount = 0;
        Codec codec = Codec.crc(alloc);
        AllocationObserver observer = new AllocationObserver();
        InboundProxyHandler.Controller controller = new InboundProxyHandler.Controller();
        // Force protocol version to an unsupported version
        controller.withPayloadTransform(msg -> {
            ByteBuf bb = (ByteBuf)msg;
            bb.setByte(0, 99 & Envelope.PROTOCOL_VERSION_MASK);
            return msg;
        });

        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withAllocationObserver(observer)
                                                            .withProxyController(controller)
                                                            .build();
        Server server = server(configurator);
        Client client = new Client(codec, messageCount);
        server.start();
        client.connect(address, port);
        assertFalse(client.isConnected());
        assertThat(client.getConnectionError())
            .isNotNull()
            .matches(message ->
                message.error.getMessage()
                             .equals("Invalid or unsupported protocol version (99); " +
                                     "supported versions are (3/v3, 4/v4, 5/v5, 6/v6-beta)"));
        server.stop();

        // the failure happens before any capacity is allocated
        observer.verifier().accept(0);
    }

    @Test
    public void handleIncompleteHeaderErrorDuringNegotiation() throws Throwable
    {
        // CASSANDRA-21508: a partial header (fewer than Header.LENGTH=9 bytes) carrying an unsupported
        // protocol version gives the server no stream id to route an error back to. Rather than emit an
        // unroutable error frame (which could be misapplied to another request), the server closes the
        // connection. Here the client observes a closed connection with no error frame.
        int messageCount = 0;
        Codec codec = Codec.crc(alloc);
        AllocationObserver observer = new AllocationObserver();
        InboundProxyHandler.Controller controller = new InboundProxyHandler.Controller();
        // Truncate the client's STARTUP to a partial header (< 9 bytes) and set an unsupported version.
        controller.withPayloadTransform(msg -> {
            ByteBuf bb = (ByteBuf) msg;
            ByteBuf truncated = bb.copy(0, 4);
            truncated.setByte(0, 99 & Envelope.PROTOCOL_VERSION_MASK);
            bb.release();
            return truncated;
        });

        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withAllocationObserver(observer)
                                                            .withProxyController(controller)
                                                            .build();
        Server server = server(configurator);
        Client client = new Client(codec, messageCount);
        server.start();
        client.connect(address, port);

        // The server cannot recover a stream id from the incomplete header, so it closes the connection
        // without sending an error frame.
        assertFalse(client.isConnected());
        assertThat(client.getConnectionError()).isNull();
        server.stop();

        // the failure happens before any capacity is allocated
        observer.verifier().accept(0);
    }

    @Test
    public void handleFrameCorruptionAfterNegotiation() throws Throwable
    {
        // A corrupt messaging frame should terminate the connection as clients
        // generally don't track which stream IDs are present in the frame, and the
        // server has no way to signal which streams are affected.
        // Before closing, the server should send an ErrorMessage to inform the
        // client of the corrupt message.
        Function<ByteBuf, ByteBuf> corruptor = msg -> {
            flipBit(msg, msg.readableBytes() / 2);
            return msg;
        };
        IntFunction<Envelope> envelopeProvider = i -> randomEnvelope(i, Message.Type.OPTIONS);
        Predicate<ErrorMessage> errorCheck =
            error -> error.error.getMessage().contains("unrecoverable CRC mismatch detected in frame body");

        // expected allocated bytes are 0 as the errors happen before allocation
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, corruptor, 0, errorCheck);
        testFrameCorruption(1, Codec.lz4(alloc), envelopeProvider, corruptor, 0, errorCheck);

        // we don't do more rounds with higher message count as the connection
        // will be closed when the first corrupt frame is encountered
    }

    @Test
    public void rejectsOversizedStartupBeforeDecodingOptions() throws Exception
    {
        // The encoded STARTUP envelope limit is:
        // Header (9) + map count (2) + one option (2 + 4 + 2 + 8) = 27 bytes.
        //
        // CQL_VERSION is 11 bytes and its value is 5 bytes, making the
        // actual envelope size 9 + 2 + 2 + 11 + 2 + 5 = 31 bytes.
        // This remains well below the global native transport frame limit.

        try (WithProperties ignored = new WithProperties()
                                      .set(CassandraRelevantProperties.STARTUP_CLIENT_OPTION_MAX_COUNT, 1)
                                      .set(CassandraRelevantProperties.STARTUP_CLIENT_OPTION_KEY_MAX_LENGTH, 4)
                                      .set(CassandraRelevantProperties.STARTUP_CLIENT_OPTION_VALUE_MAX_LENGTH, 8))
        {
            Codec codec = Codec.crc(alloc);
            ServerConfigurator configurator = ServerConfigurator.builder().build();
            Server server = server(configurator);
            Client client = new Client(codec, 0);

            Map<String, String> options = new HashMap<>();
            options.put(StartupMessage.CQL_VERSION, QueryProcessor.CQL_VERSION.toString());

            try
            {
                server.start();
                client.connect(address, port, options);

                assertThat(client.getConnectionError()).isNotNull();
                assertThat(client.getConnectionError().error.getMessage())
                .contains("Request is too big")
                .contains("length 31")
                .contains("maximum allowed length 27");

                assertEquals(0, client.connectionErrorStreamId);
                assertFalse(client.isConnected());
            }
            finally
            {
                client.stop();
                server.stop();
            }
        }
    }

    @Test
    public void rejectsOversizedPreStartupMessage() throws Exception
    {
        // Before STARTUP the server accepts only OPTIONS, whose body is empty, and STARTUP, so the STARTUP limit bounds
        // every opcode on the initial pipeline. Claim a body one byte over it under the OPTIONS opcode: the decoder
        // enters discard mode on the header, drops the body as it arrives instead of buffering it, and answers with an
        // error once the body has been consumed. Without the bound it would buffer the whole body and answer SUPPORTED,
        // and an unauthenticated client could pin native_transport_max_frame_size bytes per connection by claiming that
        // much and never completing the body.
        Server server = server(ServerConfigurator.builder().build());
        server.start();
        try (Socket socket = new Socket(address, port))
        {
            socket.setSoTimeout((int) TimeUnit.SECONDS.toMillis(10));
            long limit = StartupMessage.maxEncodedSize();
            int bodyLength = (int) (limit - Envelope.Header.LENGTH + 1);
            ByteBuffer header = ByteBuffer.allocate(Envelope.Header.LENGTH);
            header.put((byte) Message.Direction.REQUEST.addToVersion(ProtocolVersion.V5.asInt()));
            header.put((byte) 0);                                       // flags
            header.putShort((short) 1);                                 // stream id
            header.put((byte) Message.Type.OPTIONS.opcode);
            header.putInt(bodyLength);
            socket.getOutputStream().write(header.array());
            socket.getOutputStream().write(new byte[bodyLength]);
            socket.getOutputStream().flush();

            DataInputStream in = new DataInputStream(socket.getInputStream());
            byte[] responseHeader = new byte[Envelope.Header.LENGTH];
            in.readFully(responseHeader);
            ByteBuffer response = ByteBuffer.wrap(responseHeader);
            response.get();                                             // version
            response.get();                                             // flags
            assertEquals(1, response.getShort());
            assertEquals(Message.Type.ERROR.opcode, response.get());
            byte[] body = new byte[response.getInt()];
            in.readFully(body);
            ByteBuffer error = ByteBuffer.wrap(body);
            error.getInt();                                             // error code
            int messageLength = error.getShort();
            String message = new String(body, error.position(), messageLength, StandardCharsets.UTF_8);
            assertThat(message).contains("Request is too big")
                               .contains("length " + (limit + 1))
                               .contains("maximum allowed length " + limit);
        }
        finally
        {
            server.stop();
        }
    }

    @Test
    public void handleCorruptionOfLargeMessageFrame() throws Throwable
    {
        // A corrupt messaging frame should terminate the connection as clients
        // generally don't track which stream IDs are present in the frame, and the
        // server has no way to signal which streams are affected.
        // Before closing, the server should send an ErrorMessage to inform the
        // client of the corrupt message.
        // Client needs to expect multiple responses or else awaitResponses returns
        // after the error is first received and we race between handling the exception
        // caused by remote disconnection and checking the connection status.

        Function<ByteBuf, ByteBuf> corruptor = new Function<>()
        {
            // Don't corrupt the first frame as this would fail early and bypass capacity allocation.
            // Instead, allow enough bytes to fill the first frame through untouched. Then, corrupt
            // a byte which will be in the second frame of the large message .
            int seenBytes = 0;
            int corruptedByte = 0;

            public ByteBuf apply(ByteBuf msg)
            {
                // Will the current buffer size take us into the second frame? If so, corrupt it
                if (corruptedByte == 0 && seenBytes + msg.readableBytes() > MAX_FRAMED_PAYLOAD_SIZE * 3 / 2)
                {
                    logger.info("Corrupting");
                    corruptedByte = msg.readerIndex() + 100;
                    flipBit(msg, corruptedByte);
                }
                else
                {
                    logger.info("Skipping");
                    seenBytes += msg.readableBytes();
                }

                return msg;
            }
        };

        int totalBytesPerEnvelope = MAX_FRAMED_PAYLOAD_SIZE * 3 / 2; // make sure we send 2 frame and no more
        IntFunction<Envelope> envelopeProvider = i -> randomEnvelope(i, Message.Type.OPTIONS, totalBytesPerEnvelope, totalBytesPerEnvelope);
        Predicate<ErrorMessage> errorCheck =
            error -> error.error.getMessage().contains("unrecoverable CRC mismatch detected in frame body");

        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, corruptor, totalBytesPerEnvelope, errorCheck);
    }

    @Test
    public void testCorruptFrameOfLargeMessageReleasesCapacityOnce() throws Throwable
    {
        // a later frame of a request being accumulated is corrupt
        HoldingConsumer consumer = new HoldingConsumer();
        Queue<ErrorMessage> errors = sendLargeMessageWhileHoldingRequest(consumer,
                                                                         new AllocationObserver(false),
                                                                         () -> {},
                                                                         MAX_FRAMED_PAYLOAD_SIZE * 5 / 2,
                                                                         corruptByteAt(MAX_FRAMED_PAYLOAD_SIZE + 1000));
        assertCrcErrorOnly(errors);

        // a request is rejected because the dispatcher queue is full, and its last frame is corrupt
        HoldingConsumer queueFull = new HoldingConsumer();
        errors = sendLargeMessageWhileHoldingRequest(queueFull,
                                                     new AllocationObserver(false),
                                                     () -> queueFull.hasQueueCapacity = false,
                                                     MAX_FRAMED_PAYLOAD_SIZE * 3 / 2,
                                                     corruptByteAt(MAX_FRAMED_PAYLOAD_SIZE + 1000));
        assertCrcErrorOnly(errors);
    }

    @Test
    public void testLargeMessageReleasesCapacityWhenConnectionClosesBeforeLastFrame() throws Throwable
    {
        int messageSize = MAX_FRAMED_PAYLOAD_SIZE * 3 / 2;

        // a request being accumulated
        HoldingConsumer consumer = new HoldingConsumer();
        sendLargeMessageWhileHoldingRequest(consumer, new AllocationObserver(false), () -> {}, messageSize,
                                            closeAt(MAX_FRAMED_PAYLOAD_SIZE + 1000, consumer));

        // a request rejected because the dispatcher queue is full
        HoldingConsumer queueFull = new HoldingConsumer();
        sendLargeMessageWhileHoldingRequest(queueFull, new AllocationObserver(false), () -> queueFull.hasQueueCapacity = false,
                                            messageSize, closeAt(MAX_FRAMED_PAYLOAD_SIZE + 1000, queueFull));

        // a request rejected because it would exceed the endpoint limit on bytes in flight
        consumer = new HoldingConsumer();
        AllocationObserver observer = new AllocationObserver(false);
        sendLargeMessageWhileHoldingRequest(consumer, observer, () -> observer.endpoint.setLimit(HELD_REQUEST_SIZE + 1),
                                            messageSize, closeAt(MAX_FRAMED_PAYLOAD_SIZE + 1000, consumer));

        // a request larger than the maximum message size
        long maxMessageSize = DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes();
        try
        {
            consumer = new HoldingConsumer();
            sendLargeMessageWhileHoldingRequest(consumer, new AllocationObserver(false),
                                                () -> DatabaseDescriptor.setNativeTransportMaxMessageSizeInBytes(MAX_FRAMED_PAYLOAD_SIZE),
                                                messageSize, closeAt(MAX_FRAMED_PAYLOAD_SIZE + 1000, consumer));
        }
        finally
        {
            DatabaseDescriptor.setNativeTransportMaxMessageSizeInBytes(maxMessageSize);
        }
    }

    @Test
    public void testLargeMessageCompletedByFirstFrameReleasesCapacityOnce() throws Throwable
    {
        // a frame not marked self-contained holds a whole request; once the request has completed, closing the
        // connection must not release the request's capacity again

        // the request is processed, and its capacity released as flushing its response would
        HoldingConsumer consumer = new HoldingConsumer();
        Queue<ErrorMessage> errors = sendWhileHoldingRequest(consumer,
                                                             new AllocationObserver(false),
                                                             () -> {},
                                                             Function.identity(),
                                                             sendInUncontainedFrameThenClose(consumer, client -> consumer.dispatched.get() == 2));
        assertThat(errors).isEmpty();

        // the request is rejected because the dispatcher queue is full
        HoldingConsumer queueFull = new HoldingConsumer();
        errors = sendWhileHoldingRequest(queueFull,
                                         new AllocationObserver(false),
                                         () -> queueFull.hasQueueCapacity = false,
                                         Function.identity(),
                                         sendInUncontainedFrameThenClose(queueFull, client -> !client.inboundMessages.isEmpty()));
        assertThat(errors).hasSize(1);
        assertThat(errors.peek().error.getMessage()).contains("Request has spent over");
    }

    private static void assertCrcErrorOnly(Queue<ErrorMessage> errors)
    {
        assertThat(errors).hasSize(1);
        assertThat(errors.peek().error.getMessage()).contains("unrecoverable CRC mismatch detected in frame body");
    }

    // Flips a bit of the byte at the given offset of what the server receives
    private Function<ByteBuf, ByteBuf> corruptByteAt(long offset)
    {
        return new Function<ByteBuf, ByteBuf>()
        {
            long seenBytes = 0;

            public ByteBuf apply(ByteBuf msg)
            {
                if (seenBytes <= offset && offset < seenBytes + msg.readableBytes())
                    flipBit(msg, msg.readerIndex() + (int) (offset - seenBytes));
                seenBytes += msg.readableBytes();
                return msg;
            }
        };
    }

    // Passes on what the server receives up to the given offset, then closes the server's side of the connection
    private static Function<ByteBuf, ByteBuf> closeAt(long offset, HoldingConsumer consumer)
    {
        return new Function<ByteBuf, ByteBuf>()
        {
            long seenBytes = 0;

            public ByteBuf apply(ByteBuf msg)
            {
                long remaining = offset - seenBytes;
                seenBytes += msg.readableBytes();
                if (remaining < msg.readableBytes())
                {
                    msg.writerIndex(msg.readerIndex() + (int) Math.max(0, remaining));
                    consumer.channel.eventLoop().execute(consumer.channel::close);
                }
                return msg;
            }
        };
    }

    @Test
    public void testSingleFrameMessageWaitsForCapacityWithoutThrowOnOverload() throws Throwable
    {
        int messageSize = HELD_REQUEST_SIZE / 2;
        HoldingConsumer consumer = new HoldingConsumer();
        AllocationObserver observer = new AllocationObserver(false);
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(new FixedDecoder())
                                                            .build();
        Server server = server(configurator);
        Client client = new Client(Codec.crc(alloc), 0);
        server.start();
        long endpointLimit = -1;
        Flusher.FlushItem.Framed first = null;
        try
        {
            client.connect(address, port);
            client.send(randomEnvelope(1, Message.Type.OPTIONS, HELD_REQUEST_SIZE, HELD_REQUEST_SIZE));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> consumer.held != null);
            first = consumer.held;
            endpointLimit = observer.endpoint.limit();

            // the request fits within the endpoint limit only once the held request is released
            observer.endpoint.setLimit(HELD_REQUEST_SIZE + messageSize - 1);
            client.send(randomEnvelope(2, Message.Type.OPTIONS, messageSize, messageSize));
            // the request has tried to acquire its capacity while the held request is in flight
            Awaitility.await()
                      .atMost(10, TimeUnit.SECONDS)
                      .until(() -> observer.endpointAllocationTotal() == HELD_REQUEST_SIZE + messageSize);
            // the server has finished with the request's frame once a task submitted now has run
            consumer.channel.eventLoop().submit(() -> {}).get(10, TimeUnit.SECONDS);
            assertThat(consumer.held).isSameAs(first);
            assertThat(observer.endpoint.using()).isEqualTo(HELD_REQUEST_SIZE);

            consumer.held = null;
            consumer.channel.eventLoop().submit(first::release).get(10, TimeUnit.SECONDS);
            first = null;
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> consumer.held != null);
            assertThat(consumer.held.requestEnvelope.header.streamId).isEqualTo(2);
            assertThat(observer.endpoint.using()).isEqualTo(messageSize);
        }
        finally
        {
            if (first != null && first != consumer.held)
                first.release();
            if (consumer.held != null)
                consumer.held.release();
            if (endpointLimit >= 0)
                observer.endpoint.setLimit(endpointLimit);
            client.stop();
            server.stop();
        }
    }

    @Test
    public void testTooBigSingleFrameMessageIsRejected() throws Throwable
    {
        testTooBigSingleFrameMessageIsRejected(Message.Type.OPTIONS);
    }

    @Test
    public void testTooBigSingleFrameMessageOfResponseTypeIsRejected() throws Throwable
    {
        testTooBigSingleFrameMessageIsRejected(Message.Type.RESULT);
    }

    private void testTooBigSingleFrameMessageIsRejected(Message.Type type) throws Throwable
    {
        HoldingConsumer consumer = new HoldingConsumer();
        AllocationObserver observer = new AllocationObserver(false);
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(new FixedDecoder())
                                                            .build();
        Server server = server(configurator);
        Client client = new Client(Codec.crc(alloc), 1);
        server.start();
        long maxMessageSize = DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes();
        try
        {
            DatabaseDescriptor.setNativeTransportMaxMessageSizeInBytes(HELD_REQUEST_SIZE - 1);
            client.connect(address, port);
            client.send(randomEnvelope(1, type, HELD_REQUEST_SIZE, HELD_REQUEST_SIZE));
            client.awaitResponses();
            Envelope response = client.pollResponses();
            assertThat(response.header.streamId).isEqualTo(1);
            ErrorMessage error = (ErrorMessage) Message.responseDecoder().decode(client.channel, response);
            response.release();
            assertThat(error.error).isInstanceOf(InvalidRequestException.class);
            assertThat(error.error.getMessage()).contains("exceeds allowed maximum of " + (HELD_REQUEST_SIZE - 1));
            assertThat(consumer.held).isNull();

            // the next request on the connection is processed
            client.send(randomEnvelope(2, Message.Type.OPTIONS, HELD_REQUEST_SIZE / 2, HELD_REQUEST_SIZE / 2));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> consumer.held != null);
            assertThat(consumer.held.requestEnvelope.header.streamId).isEqualTo(2);
            assertThat(observer.endpoint.using()).isEqualTo(HELD_REQUEST_SIZE / 2);
        }
        finally
        {
            DatabaseDescriptor.setNativeTransportMaxMessageSizeInBytes(maxMessageSize);
            if (consumer.held != null)
                consumer.held.release();
            client.stop();
            server.stop();
        }
    }

    @Test
    public void fatalErrorFrameIsFlushedBeforeChannelClose()
    {
        // CASSANDRA-21508: the post-V5 exception handler must close the connection only AFTER the diagnostic
        // error frame has been flushed. If it closes synchronously right after writeAndFlush, a write that
        // can't drain immediately (TCP backpressure, TLS, large frame) is aborted and the client never sees
        // the error. Simulate "write cannot complete synchronously" with an outbound handler that captures
        // the write promise without completing it - the handler must not have closed the channel yet.
        StallingOutboundHandler stall = new StallingOutboundHandler();
        EmbeddedChannel channel = new EmbeddedChannel()
        {
            // client_error_reporting_exclusions (SubnetGroups.contains) requires a real InetSocketAddress;
            // EmbeddedChannel's default remote address is not one, so supply a loopback address.
            @Override
            protected SocketAddress remoteAddress0()
            {
                return new InetSocketAddress("127.0.0.1", 9042);
            }
        };
        channel.pipeline().addLast(stall);
        channel.pipeline().addLast(ExceptionHandlers.postV5Handler(FrameEncoderCrc.instance.allocator(),
                                                                   ProtocolVersion.V5));

        // Fatal protocol error, no recoverable stream id -> handler encodes an error frame and fatally closes.
        channel.pipeline().fireExceptionCaught(ProtocolException.toFatalException(new ProtocolException("boom")));

        // The error frame was handed to the outbound pipeline...
        assertNotNull("expected the handler to write an error frame", stall.writePromise);
        // ...but since that write has not completed, the channel must still be open. The buggy synchronous
        // ctx.close() would have already closed it here.
        assertTrue("channel must not close before the error frame is flushed", channel.isOpen());

        // Once the write completes, the deferred close fires.
        stall.writePromise.setSuccess();
        assertFalse("channel should close after the error frame is flushed", channel.isOpen());
    }

    @Test
    public void releasesStartupAllocationWhenResponseWriteFails() throws Exception
    {
        // processing the STARTUP records client metrics
        ClientMetrics.instance.init(null);
        // no other test connects from this address
        InetAddress peer = InetAddress.getByName("127.0.0.2");
        EmbeddedChannel channel = new EmbeddedChannel()
        {
            @Override
            protected SocketAddress remoteAddress0()
            {
                return new InetSocketAddress(peer, 9042);
            }
        };
        FailingOutboundHandler failing = new FailingOutboundHandler();
        channel.pipeline().addLast(failing);
        channel.pipeline().addLast(new InitialConnectionHandler(new Envelope.Decoder(StartupMessage.maxEncodedSize()),
                                                                (ch, version) -> new ServerConnection(ch, version, new NoOpTracker()),
                                                                ServerConfigurator.builder().build()));

        // held across the STARTUP, so the connection allocates from this instance
        ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(peer);
        Map<String, String> options = new HashMap<>();
        options.put(StartupMessage.CQL_VERSION, QueryProcessor.CQL_VERSION.toString());
        Envelope startup = new StartupMessage(options).encode(ProtocolVersion.V5, 0);
        channel.writeInbound(Unpooled.wrappedBuffer(startup.encodeHeader(), startup.body));

        assertEquals(Message.Type.READY, failing.written.get(0));
        assertFalse(channel.isOpen());
        assertEquals(0, allocator.endpointUsing());

        // releasing the last reference removes the allocator, so the next lookup creates a new one
        allocator.release();
        ClientResourceLimits.Allocator next = ClientResourceLimits.getAllocatorForEndpoint(peer);
        next.release();
        assertNotSame(allocator, next);
    }

    @Test
    public void releasesStartupAllocationWhenClientResetsConnection() throws Throwable
    {
        int connections = 128;
        CountDownLatch closed = new CountDownLatch(connections);
        AtomicInteger failedWrites = new AtomicInteger();
        CountDownLatch active = new CountDownLatch(connections);
        CountDownLatch readyToWrite = new CountDownLatch(connections);
        ServerConfigurator configurator = new ServerConfigurator(ServerConfigurator.builder())
        {
            @Override
            protected void onInitialPipelineReady(ChannelPipeline pipeline)
            {
                // next to the initial handler, so that it sees the READY envelope and its promise
                ChannelHandlerContext initial = pipeline.context(InitialConnectionHandler.class);
                pipeline.addBefore(initial.name(), null, new ChannelDuplexHandler()
                {
                    private Object pendingReady;
                    private ChannelPromise pendingPromise;

                    @Override
                    public void channelActive(ChannelHandlerContext ctx)
                    {
                        active.countDown();
                        ctx.fireChannelActive();
                    }

                    @Override
                    public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
                    {
                        if (msg instanceof Envelope && ((Envelope) msg).header.type == Message.Type.READY)
                        {
                            promise.addListener(future -> {
                                if (!future.isSuccess())
                                    failedWrites.incrementAndGet();
                            });
                            // hold READY until the client has reset the connection, so that writing it fails
                            pendingReady = msg;
                            pendingPromise = promise;
                            readyToWrite.countDown();
                            return;
                        }
                        ctx.write(msg, promise);
                    }

                    @Override
                    public void channelInactive(ChannelHandlerContext ctx)
                    {
                        flushPendingReady(ctx);
                        closed.countDown();
                        ctx.fireChannelInactive();
                    }

                    private void flushPendingReady(ChannelHandlerContext ctx)
                    {
                        Object msg = pendingReady;
                        if (msg != null)
                        {
                            ChannelPromise promise = pendingPromise;
                            pendingReady = null;
                            pendingPromise = null;
                            ctx.writeAndFlush(msg, promise);
                        }
                    }
                });
            }
        };
        Server server = server(configurator);
        server.start();
        ClientResourceLimits.Allocator allocator = ClientResourceLimits.getAllocatorForEndpoint(address);
        Map<String, String> options = Map.of(StartupMessage.CQL_VERSION, QueryProcessor.CQL_VERSION.toString());

        ExecutorService pool = Executors.newFixedThreadPool(connections);
        try
        {
            CountDownLatch start = new CountDownLatch(connections);
            Envelope envelope = new StartupMessage(options).encode(ProtocolVersion.V5, 0);
            ByteBuf buffer = Unpooled.wrappedBuffer(envelope.encodeHeader(), envelope.body);
            byte[] startup = ByteBufUtil.getBytes(buffer);
            buffer.release();

            List<Future<?>> clients = new ArrayList<>();
            for (int i = 0; i < connections; i++)
            {
                clients.add(pool.submit(() -> {
                    start.countDown();
                    start.await();

                    try (Socket socket = new Socket())
                    {
                        socket.connect(new InetSocketAddress(address, port), 10000);
                        // wait until the server has accepted and registered every channel before sending a reset: on
                        // macOS with NIO, an earlier reset makes setting TCP_NODELAY on the accepted socket fail, and
                        // Netty drops the channel without registering it
                        assertThat(active.await(10, TimeUnit.SECONDS)).isTrue();
                        socket.setSoLinger(true, 0);
                        socket.getOutputStream().write(startup);
                        // wait until every server is about to write READY, then close with a reset
                        assertThat(readyToWrite.await(10, TimeUnit.SECONDS)).isTrue();
                    }
                    return null;
                }));
            }

            for (Future<?> client : clients)
                client.get(1, TimeUnit.MINUTES);
            assertThat(closed.await(10, TimeUnit.SECONDS)).isTrue();
            assertThat(failedWrites.get()).isEqualTo(connections);
            Awaitility.await()
                      .atMost(10, TimeUnit.SECONDS)
                      .untilAsserted(() -> {
                          assertEquals(0, allocator.endpointUsing());
                          assertEquals(0, allocator.globallyUsing());
                      });
        }
        finally
        {
            pool.shutdownNow();
            allocator.release();
            server.stop();
        }
    }

    @Test
    public void testCloseWhilePausedWithQueuedFrames() throws Throwable
    {
        // The rate limiter pauses the connection at the first frame of a large message, the message's second frame is
        // queued behind the pause and the rest never arrives, and the connection closes before the pause ends.
        NonBlockingRateLimiter limiter = new NonBlockingRateLimiter(1, 0, new Ticker()
        {
            public long read()
            {
                return 0;
            }
        });
        limiter.reserveAndGetDelay(TimeUnit.SECONDS);

        int bytesToDeliver = MAX_FRAMED_PAYLOAD_SIZE * 5 / 2;
        AllocationObserver observer = new AllocationObserver();
        InboundProxyHandler.Controller controller = new InboundProxyHandler.Controller();
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withAllocationObserver(observer)
                                                            .withProxyController(controller)
                                                            .withRequestRateLimiter(limiter)
                                                            .build();
        Server server = server(configurator);
        Client client = new Client(Codec.crc(alloc), 0);
        boolean rateLimitingEnabled = DatabaseDescriptor.getNativeTransportRateLimitingEnabled();
        DatabaseDescriptor.setNativeTransportRateLimitingEnabled(true);
        try
        {
            server.start();
            client.connect(address, port);
            assertTrue(configurator.waitUntilReady());

            int pausedBefore = ClientMetrics.instance.getNumberOfPausedConnections();
            AtomicBoolean pausedAtClose = new AtomicBoolean();
            controller.withPayloadTransform(new Function<ByteBuf, ByteBuf>()
            {
                int delivered = 0;

                public ByteBuf apply(ByteBuf msg)
                {
                    int toDeliver = Math.min(msg.readableBytes(), bytesToDeliver - delivered);
                    msg.writerIndex(msg.readerIndex() + toDeliver);
                    delivered += toDeliver;
                    if (delivered == bytesToDeliver && configurator.channel.isOpen())
                    {
                        pausedAtClose.set(ClientMetrics.instance.getNumberOfPausedConnections() > pausedBefore);
                        configurator.channel.close();
                    }
                    return msg;
                }
            });

            client.send(randomEnvelope(0, Message.Type.OPTIONS, MAX_FRAMED_PAYLOAD_SIZE * 4, MAX_FRAMED_PAYLOAD_SIZE * 4));
            assertTrue(client.channel.closeFuture().await(10, TimeUnit.SECONDS));
            assertTrue(pausedAtClose.get());

            assertTrue(observer.handlerClosed.await(10, TimeUnit.SECONDS));
            observer.verifier().accept(client.sendSize);
        }
        finally
        {
            DatabaseDescriptor.setNativeTransportRateLimitingEnabled(rateLimitingEnabled);
            client.stop();
            server.stop();
        }
    }

    @Test
    public void errorFramePayloadIsHandedOffAndNotReleasedByHandler()
    {
        AtomicReference<FrameEncoder.Payload> captured = new AtomicReference<>();
        FrameEncoder.PayloadAllocator spyingAllocator = (isSelfContained, capacity) -> {
            FrameEncoder.Payload payload = Mockito.spy(FrameEncoderCrc.instance.allocator().allocate(isSelfContained, capacity));
            captured.set(payload);
            return payload;
        };

        StallingOutboundHandler stall = new StallingOutboundHandler();
        EmbeddedChannel channel = new EmbeddedChannel()
        {
            @Override
            protected SocketAddress remoteAddress0()
            {
                return new InetSocketAddress("127.0.0.1", 9042);
            }
        };
        channel.pipeline()
               .addLast(stall)
               .addLast(ExceptionHandlers.postV5Handler(spyingAllocator, ProtocolVersion.V5))
               .fireExceptionCaught(ProtocolException.toFatalException(new ProtocolException("boom")));

        FrameEncoder.Payload payload = captured.get();
        assertThat(payload).as("expected the handler to encode an error frame payload").isNotNull();
        assertThat(stall.writePromise).as("expected the handler to write the error frame").isNotNull();
        Mockito.verify(payload, Mockito.never()).release();
    }

    @Test
    public void testAquireAndRelease()
    {
        acquireAndRelease(10, 100, Codec.crc(alloc));
        acquireAndRelease(10, 100, Codec.lz4(alloc));

        acquireAndRelease(100, 1000, Codec.crc(alloc));
        acquireAndRelease(100, 1000, Codec.lz4(alloc));

        acquireAndRelease(1000, 10000, Codec.crc(alloc));
        acquireAndRelease(1000, 10000, Codec.lz4(alloc));
    }

    private void acquireAndRelease(int minMessages, int maxMessages, Codec codec)
    {
        final int messageCount = minMessages + random.nextInt(maxMessages - minMessages);
        logger.info("Sending total of {} messages", messageCount);

        TestConsumer consumer = new TestConsumer(new ResultMessage.Void(), codec.encoder);
        AllocationObserver observer = new AllocationObserver();
        Message.Decoder<Message.Request> decoder = new FixedDecoder();
        Predicate<Envelope.Header> responseMatcher = h -> h.type == Message.Type.RESULT;
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(decoder)
                                                            .build();

        runTest(configurator, codec, messageCount, (i) -> randomEnvelope(i, Message.Type.OPTIONS), responseMatcher, observer.verifier());
    }

    @Test
    public void releaseLargeMessageBuffers()
    {
        releaseLargeMessageBuffers(Codec.crc(alloc));
        releaseLargeMessageBuffers(Codec.lz4(alloc));
    }

    @Test
    public void releaseMalformedLargeMessageBuffers()
    {
        releaseMalformedLargeMessageBuffers(Codec.crc(alloc));
        releaseMalformedLargeMessageBuffers(Codec.lz4(alloc));
    }

    @Test
    public void releaseOverflowLargeMessageBuffers()
    {
        BufferPool bufferPool = BufferPools.forNetworking();
        long initialUsedSize = bufferPool.usedSizeInBytes();
        long initialOverflowSize = bufferPool.overflowMemoryInBytes();
        List<ByteBuffer> pooledBuffers = new ArrayList<>();

        try
        {
            ByteBuffer buffer;
            do
            {
                buffer = bufferPool.get(BufferPool.NORMAL_CHUNK_SIZE, BufferType.OFF_HEAP);
                pooledBuffers.add(buffer);
            }
            while (bufferPool.overflowMemoryInBytes() <= initialOverflowSize);

            pooledBuffers.remove(pooledBuffers.size() - 1);
            bufferPool.put(buffer);
            awaitBufferPoolUsage(bufferPool,
                                 initialUsedSize + (long) pooledBuffers.size() * BufferPool.NORMAL_CHUNK_SIZE,
                                 initialOverflowSize);

            long misses = bufferPool.metrics().misses.getCount();
            releaseLargeMessageBuffers(Codec.crc(alloc));
            assertThat(bufferPool.metrics().misses.getCount()).isGreaterThan(misses);
        }
        finally
        {
            pooledBuffers.forEach(bufferPool::put);
        }
        awaitBufferPoolUsage(bufferPool, initialUsedSize, initialOverflowSize);
    }

    private void releaseLargeMessageBuffers(Codec codec)
    {
        BufferPool bufferPool = BufferPools.forNetworking();
        long initialUsedSize = bufferPool.usedSizeInBytes();
        long initialOverflowSize = bufferPool.overflowMemoryInBytes();
        int messageCount = 8;
        int messageSize = MAX_FRAMED_PAYLOAD_SIZE * 3 / 2;

        TestConsumer consumer = new TestConsumer(new ResultMessage.Void(), codec.encoder);
        AllocationObserver observer = new AllocationObserver();
        Predicate<Envelope.Header> responseMatcher = h -> h.type == Message.Type.RESULT;
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(new FixedDecoder())
                                                            .build();

        runTest(configurator,
                codec,
                messageCount,
                i -> randomEnvelope(i, Message.Type.OPTIONS, messageSize, messageSize),
                responseMatcher,
                observer.verifier());

        awaitBufferPoolUsage(bufferPool, initialUsedSize, initialOverflowSize);
    }

    private void releaseMalformedLargeMessageBuffers(Codec codec)
    {
        BufferPool bufferPool = BufferPools.forNetworking();
        long initialUsedSize = bufferPool.usedSizeInBytes();
        long initialOverflowSize = bufferPool.overflowMemoryInBytes();
        int messageCount = 8;
        int messageSize = MAX_FRAMED_PAYLOAD_SIZE * 3 / 2;
        ProtocolException error = new ProtocolException("Malformed large message");

        AllocationObserver observer = new AllocationObserver();
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(new FixedDecoder(ignored -> true, error))
                                                            .build();

        runTest(configurator,
                codec,
                messageCount,
                i -> randomEnvelope(i, Message.Type.OPTIONS, messageSize, messageSize),
                header -> header.type == Message.Type.ERROR,
                observer.verifier());

        awaitBufferPoolUsage(bufferPool, initialUsedSize, initialOverflowSize);
    }

    private void awaitBufferPoolUsage(BufferPool bufferPool, long usedSize, long overflowSize)
    {
        // an earlier test's connection can return its buffers after the starting usage was read
        Awaitility.await().atMost(10, TimeUnit.SECONDS).untilAsserted(() ->
        {
            assertThat(bufferPool.usedSizeInBytes()).isLessThanOrEqualTo(usedSize);
            assertThat(bufferPool.overflowMemoryInBytes()).isLessThanOrEqualTo(overflowSize);
        });
    }

    @Test
    public void testRecoverableEnvelopeDecodingErrors()
    {
        // If an error is encountered while decoding an Envelope header,
        // it should be possible to continue processing subsequent Envelopes
        // by skipping the Envelope body. For instance, a ProtocolException
        // caused by an invalid opcode or version flag in the header should
        // not require the connection to be terminated. Instead, an error
        // response should be returned with the correct stream id and further
        // Envelopes processed as normal.

        // every other message should error while extracting the Envelope header
        IntPredicate shouldError = i -> i % 2 == 0;
        testEnvelopeDecodingErrors(10, shouldError, Codec.crc(alloc));
        testEnvelopeDecodingErrors(10, shouldError, Codec.lz4(alloc));

        testEnvelopeDecodingErrors(100, shouldError, Codec.crc(alloc));
        testEnvelopeDecodingErrors(100, shouldError, Codec.lz4(alloc));

        testEnvelopeDecodingErrors(1000, shouldError, Codec.crc(alloc));
        testEnvelopeDecodingErrors(1000, shouldError, Codec.lz4(alloc));
    }

    private void testEnvelopeDecodingErrors(int messageCount, IntPredicate shouldError, Codec codec)
    {
        TestConsumer consumer = new TestConsumer(new ResultMessage.Void(), codec.encoder);
        AllocationObserver observer = new AllocationObserver(false);
        Message.Decoder<Message.Request> decoder = new FixedDecoder();

        // mutate the request from the erroring streams to have an invalid opcode (99)
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(shouldError, b -> b.put(4, (byte)99));

        Predicate<Envelope.Header> responseMatcher =
        h ->  (shouldError.test(h.streamId) && h.type == Message.Type.ERROR) || h.type == Message.Type.RESULT;

        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(decoder)
                                                            .build();

        runTest(configurator, codec, messageCount, envelopeProvider, responseMatcher, observer.verifier());
    }

    @Test
    public void testRecoverableBetaFlagEnvelopeErrors()
    {
        // CASSANDRA-21508: a V6 (beta) envelope header with the USE_BETA flag unset is an
        // invalid but *recoverable* protocol error, exactly like an unknown opcode. The server should
        // return an ERROR on the offending stream id and continue processing subsequent envelopes on the
        // same connection.

        // every other message advertises V6 with USE_BETA unset and should error while extracting the header
        IntPredicate shouldError = i -> i % 2 == 0;
        testBetaFlagEnvelopeErrors(10, shouldError, Codec.crc(alloc));
        testBetaFlagEnvelopeErrors(10, shouldError, Codec.lz4(alloc));

        testBetaFlagEnvelopeErrors(100, shouldError, Codec.crc(alloc));
    }

    private void testBetaFlagEnvelopeErrors(int messageCount, IntPredicate shouldError, Codec codec)
    {
        TestConsumer consumer = new TestConsumer(new ResultMessage.Void(), codec.encoder);
        AllocationObserver observer = new AllocationObserver(false);
        Message.Decoder<Message.Request> decoder = new FixedDecoder();

        // Mutate the erroring streams' headers to advertise the V6 (beta) version with the USE_BETA flag
        // cleared. In the envelope header, byte 0 is the (direction & version) byte and byte 1 is the flags.
        int betaBit = 1 << Envelope.Header.Flag.USE_BETA.ordinal();
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(shouldError, b -> {
            b.put(0, (byte) ProtocolVersion.V6.asInt());     // REQUEST direction, V6 (beta)
            b.put(1, (byte) (b.get(1) & ~betaBit));          // clear USE_BETA
        });

        Predicate<Envelope.Header> responseMatcher =
        h -> (shouldError.test(h.streamId) && h.type == Message.Type.ERROR) || h.type == Message.Type.RESULT;

        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(decoder)
                                                            .build();

        runTest(configurator, codec, messageCount, envelopeProvider, responseMatcher, observer.verifier());
    }

    @Test
    public void testUnrecoverableEnvelopeDecodingErrors()
    {
        // If multiple consecutive Envelopes in a Frame cause protocol
        // exceptions during decoding, we fail fast and close the connection.
        // The reason for this is that while some protocol errors may be
        // non-fatal (e.g. an incorrect opcode, or missing BETA flag), a
        // badly behaved client could also include garbage which may render
        // any following bytes in the Frame unusable, even though the Frame
        // level CRC32 is valid for the payload.
        int maxErrorCount = DatabaseDescriptor.getConsecutiveMessageErrorsThreshold();

        // mutate the request from the erroring streams to have an invalid opcode (99)
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(ignored -> true, b -> b.put(4, (byte)99));

        Predicate<ErrorMessage> errorCheck = error -> error.error.getMessage().contains("Unknown opcode 99");
        testFrameCorruption(maxErrorCount + 1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testUnrecoverableEnvelopeDecodingErrorInLargeMessage()
    {
        // An error while decoding the Envelope header of a large message
        // is fatal, as its subsequent frames can't be skipped. Little data
        // follows the first frame, so the client reads the error before the
        // server closes the connection.
        int totalBytesPerEnvelope = MAX_FRAMED_PAYLOAD_SIZE + 1024;
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(i -> i == 0, b -> b.put(4, (byte)99),
                                                                         totalBytesPerEnvelope, totalBytesPerEnvelope);
        Predicate<ErrorMessage> errorCheck = error -> error.error.getMessage().contains("Unknown opcode 99");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testNoProcessingAfterCorruptFrame()
    {
        // Each message is in a frame of its own and both frames are written at once, so the server
        // reads them together. The second isn't processed once the corrupt first frame has failed
        // the connection.
        IntFunction<Envelope> envelopeProvider = i -> i == 0 ? randomEnvelope(i, Message.Type.OPTIONS, 200, 200)
                                                             : randomEnvelope(i, Message.Type.OPTIONS, 100, 100);
        Function<ByteBuf, ByteBuf> corruptor = new Function<ByteBuf, ByteBuf>()
        {
            boolean corrupted = false;
            public ByteBuf apply(ByteBuf msg)
            {
                if (!corrupted)
                {
                    flipBit(msg, msg.readerIndex() + 100);
                    corrupted = true;
                }
                return msg;
            }
        };
        AtomicInteger decoded = new AtomicInteger();
        FixedDecoder decoder = new FixedDecoder()
        {
            @Override
            Message.Request decode(Channel channel, Envelope source)
            {
                decoded.incrementAndGet();
                return super.decode(channel, source);
            }
        };
        Predicate<ErrorMessage> errorCheck =
            error -> error.error.getMessage().contains("unrecoverable CRC mismatch detected in frame body");
        testFrameCorruption(2, 1, Codec.crc(alloc), envelopeProvider, corruptor, 0, decoder, Client::sendFramePerEnvelopeInOneWrite, errorCheck);
        assertEquals(0, decoded.get());
    }

    @Test
    public void testMultiFrameMessageBeforeAuthentication()
    {
        // A multi-frame message on a connection that has not authenticated is a fatal error
        DatabaseDescriptor.setAuthenticator(new AllowAllAuthenticator()
        {
            @Override
            public boolean requireAuthentication()
            {
                return true;
            }
        });
        int totalBytesPerEnvelope = MAX_FRAMED_PAYLOAD_SIZE + 1024;
        IntFunction<Envelope> envelopeProvider = i -> randomEnvelope(i, Message.Type.OPTIONS, totalBytesPerEnvelope, totalBytesPerEnvelope);
        Predicate<ErrorMessage> errorCheck =
            error -> error.error.getMessage().contains(CQLMessageHandler.MULTI_FRAME_AUTH_ERROR_MESSAGE_PREFIX);
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testNegativeEnvelopeBodySize()
    {
        // A negative value for the body length of an envelope is essentially a
        // fatal exception as the stream of bytes is unrecoverable

        // the first message should error while extracting the Envelope header
        IntPredicate shouldError = i -> i == 0;
        // set the bodyLength byte to a negative value
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(shouldError, b -> b.putInt(5, -10));
        Predicate<ErrorMessage> errorCheck = error ->
            error.error.getMessage().contains("Invalid value for envelope header body length field: -10");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testEnvelopeBodyLongerThanFrame()
    {
        // the body length of the envelope is one byte more than its frame holds
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(i -> true, b -> b.putInt(5, b.getInt(5) + 1));
        Predicate<ErrorMessage> errorCheck = error ->
            error.error.getMessage().contains("Invalid value for envelope header body length field");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testInvalidEnvelopeHeaderWithBodyLongerThanFrame()
    {
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(i -> true, b -> {
            b.put(4, (byte) 99);
            b.putInt(5, Integer.MAX_VALUE);
        });
        Predicate<ErrorMessage> errorCheck = error -> error.error.getMessage().contains("Unknown opcode 99");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testUnknownOpcodeWithHighBitSet()
    {
        int maxErrorCount = DatabaseDescriptor.getConsecutiveMessageErrorsThreshold();
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(ignored -> true, b -> b.put(4, (byte) 0x80));
        Predicate<ErrorMessage> errorCheck = error -> error.error.getMessage().contains("Unknown opcode");
        testFrameCorruption(maxErrorCount + 1, maxErrorCount + 1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0,
                            new FixedDecoder(), Client::sendInOneFrame, errorCheck);
    }

    @Test
    public void testIncompleteEnvelopeHeader()
    {
        IntFunction<Envelope> envelopeProvider = incompleteHeaderEnvelopeProvider(100);
        Predicate<ErrorMessage> errorCheck = error -> error.error.getMessage().contains("Incomplete envelope header");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testIncompleteEnvelopeHeaderInLargeMessage()
    {
        IntFunction<Envelope> envelopeProvider = incompleteHeaderEnvelopeProvider(MAX_FRAMED_PAYLOAD_SIZE + 1024);
        Predicate<ErrorMessage> errorCheck = error -> error.error.getMessage().contains("Incomplete envelope header");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testWholeEnvelopeInFirstFrameOfLargeMessage()
    {
        // two envelopes that each make up the whole of a frame that isn't self-contained, then a large message
        TestConsumer consumer = new TestConsumer(new ResultMessage.Void(), Codec.crc(alloc).encoder);
        AllocationObserver observer = new AllocationObserver();
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(new FixedDecoder())
                                                            .build();
        int largeBodySize = MAX_FRAMED_PAYLOAD_SIZE + 1024;
        IntFunction<Envelope> envelopeProvider = i -> i < 2 ? randomEnvelope(i, Message.Type.OPTIONS)
                                                            : randomEnvelope(i, Message.Type.OPTIONS, largeBodySize, largeBodySize);
        BiConsumer<Client, List<Envelope>> sender = (client, envelopes) -> {
            client.sendFramePerEnvelopeInOneWrite(envelopes.subList(0, 2), false);
            client.sendThroughFlusher(envelopes.subList(2, 3));
        };
        runTest(configurator, Codec.crc(alloc), 3, envelopeProvider, sender, h -> h.type == Message.Type.RESULT, observer.verifier());
    }

    @Test
    public void testEnvelopeBodyShorterThanFirstFrameOfLargeMessage()
    {
        // the envelope ends within the first of its two frames
        int bodySize = MAX_FRAMED_PAYLOAD_SIZE + 1024;
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(i -> true, b -> b.putInt(5, 100), bodySize, bodySize);
        Predicate<ErrorMessage> errorCheck = error ->
            error.error.getMessage().contains("its first frame holds");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testEnvelopeBodyShorterThanFramesOfLargeMessage()
    {
        // the envelope ends one byte before the end of its second and last frame
        int bodySize = MAX_FRAMED_PAYLOAD_SIZE + 1024;
        IntFunction<Envelope> envelopeProvider = mutatedEnvelopeProvider(i -> true, b -> b.putInt(5, b.getInt(5) - 1),
                                                                         bodySize, bodySize);
        Predicate<ErrorMessage> errorCheck = error ->
            error.error.getMessage().contains("Invalid frame of a multi-frame envelope");
        testFrameCorruption(1, Codec.crc(alloc), envelopeProvider, Function.identity(), 0, errorCheck);
    }

    @Test
    public void testRecoverableMessageDecodingErrors()
    {
        // If an error is encountered while decoding a CQL message body
        // then it is usually safe to continue processing subsequent
        // Envelopes provided that the error is localised to the message
        // body. If, following such an error, we are able to successfully
        // extract an Envelope header from the Frame payload we continue
        // processing as normal. However, if the subsequent header cannot
        // be extracted, we infer that the corruption of the previous message
        // has rendered the entire Frame unrecoverable and close the client
        // connection.
        recoverableMessageDecodingErrorEncounteredMidFrame(10, Codec.crc(alloc));
        recoverableMessageDecodingErrorEncounteredMidFrame(10, Codec.lz4(alloc));

        recoverableMessageDecodingErrorEncounteredMidFrame(100, Codec.crc(alloc));
        recoverableMessageDecodingErrorEncounteredMidFrame(100, Codec.lz4(alloc));

        recoverableMessageDecodingErrorEncounteredMidFrame(1000, Codec.crc(alloc));
        recoverableMessageDecodingErrorEncounteredMidFrame(1000, Codec.lz4(alloc));
    }

    private void recoverableMessageDecodingErrorEncounteredMidFrame(int messageCount, Codec codec)
    {
        // Message bodies are consistent with Envelope headers, but decoding a message
        // mid-frame generates an error. A concrete example would be a BatchMessage
        // which contains SELECT statements.
        final int streamWithError = messageCount / 2;
        TestConsumer consumer = new TestConsumer(new ResultMessage.Void(), codec.encoder);
        AllocationObserver observer = new AllocationObserver();
        Message.Decoder<Message.Request> decoder =
            new FixedDecoder(i -> i == streamWithError,
                             new ProtocolException("An exception was encountered when decoding a CQL message"));

        Predicate<Envelope.Header> responseMatcher =
            h -> (h.streamId == streamWithError && h.type == Message.Type.ERROR) || h.type == Message.Type.RESULT;

        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withDecoder(decoder)
                                                            .build();

        runTest(configurator, codec, messageCount, (i) -> randomEnvelope(i, Message.Type.OPTIONS), responseMatcher, observer.verifier());
    }

    @Test
    public void testUnrecoverableMessageDecodingErrors()
    {
        // If multiple consecutive CQL Messages in a Frame cause protocol
        // exceptions during message decoding, we fail fast and close
        // the connection. The reason for this is that while some protocol
        // errors may be non-fatal (e.g. a SELECT statement contained in a
        // BatchMessage, or unknown consistency level), a badly behaved
        // client could also send garbage which may render any following
        // bytes in the Frame unusable, even though the Frame level CRC32
        // is valid for the payload.
        int maxErrorCount = DatabaseDescriptor.getConsecutiveMessageErrorsThreshold();
        final ProtocolException protocolError = new ProtocolException("Unknown opcode 99");
        IntFunction<Envelope> envelopeProvider = (i) -> randomEnvelope(i, Message.Type.OPTIONS);
        FixedDecoder decoder = new FixedDecoder(ignored -> true, protocolError);
        Function<ByteBuf, ByteBuf> frameTransform = Function.identity();
        Predicate<ErrorMessage> errorCheck = error -> error.error.getMessage().contains(protocolError.getMessage());
        testFrameCorruption(maxErrorCount + 1, Codec.crc(alloc), envelopeProvider, frameTransform, 0, decoder, errorCheck);
    }

    @Test
    public void testUnknownOpcodeClosesConnection() throws Throwable
    {
        testInvalidHeaderClosesConnection(0x04,                    // request, version 4
                                          0x00,                    // flags
                                          0x00, 0x01,              // stream id
                                          0x63,                    // opcode 0x63, not defined
                                          0x00, 0x00, 0x00, 0x00); // body length
        testInvalidHeaderClosesConnection(0x04,                    // request, version 4
                                          0x00,                    // flags
                                          0x00, 0x01,              // stream id
                                          0xFF,                    // opcode 0xFF, not defined
                                          0x00, 0x00, 0x00, 0x00); // body length
    }

    @Test
    public void testResponseOpcodeInRequestClosesConnection() throws Throwable
    {
        testInvalidHeaderClosesConnection(0x84,                    // version 4 marked as a response
                                          0x00,                    // flags
                                          0x00, 0x01,              // stream id
                                          0x05,                    // opcode OPTIONS, request only
                                          0x00, 0x00, 0x00, 0x00); // body length
    }

    @Test
    public void testBetaVersionWithoutFlagClosesConnection() throws Throwable
    {
        testInvalidHeaderClosesConnection(ProtocolVersion.V6,
                                          0x06,                    // request, version 6 (beta)
                                          0x00,                    // flags, without USE_BETA
                                          0x00, 0x01,              // stream id
                                          0x05,                    // opcode OPTIONS
                                          0x00, 0x00, 0x00, 0x00); // body length
    }

    private void testInvalidHeaderClosesConnection(int... header) throws Throwable
    {
        testInvalidHeaderClosesConnection(null, header);
    }

    // a null responseVersion is the connection's version: the current version before STARTUP, v4 after it
    private void testInvalidHeaderClosesConnection(ProtocolVersion responseVersion, int... header) throws Throwable
    {
        Server server = server(ServerConfigurator.builder().build());
        server.start();
        try
        {
            testInvalidHeaderClosesConnection(false, responseVersion, header);
            testInvalidHeaderClosesConnection(true, responseVersion, header);
        }
        finally
        {
            server.stop();
        }
    }

    private void testInvalidHeaderClosesConnection(boolean afterStartup, ProtocolVersion responseVersion, int... header) throws Throwable
    {
        try (Socket socket = new Socket(address, port))
        {
            socket.setSoTimeout(10000);
            OutputStream out = socket.getOutputStream();
            DataInputStream in = new DataInputStream(socket.getInputStream());
            if (afterStartup)
            {
                Map<String, String> options = Collections.singletonMap(StartupMessage.CQL_VERSION, QueryProcessor.CQL_VERSION.toString());
                out.write(toBytes(new StartupMessage(options).encode(ProtocolVersion.V4, 0)));
                byte[] ready = new byte[Envelope.Header.LENGTH];
                in.readFully(ready);
                assertEquals(Message.Type.READY.opcode, ready[4]);
            }

            byte[] invalid = new byte[header.length];
            for (int i = 0; i < header.length; i++)
                invalid[i] = (byte) header[i];
            out.write(invalid);

            if (responseVersion == null)
                responseVersion = afterStartup ? ProtocolVersion.V4 : ProtocolVersion.CURRENT;
            assertEquals(Message.Direction.RESPONSE.addToVersion(responseVersion.asInt()), in.read());
            byte[] response = new byte[Envelope.Header.LENGTH - 1];
            in.readFully(response);
            assertEquals(ByteBuffer.wrap(invalid, 2, 2).getShort(), ByteBuffer.wrap(response, 1, 2).getShort());
            assertEquals(Message.Type.ERROR.opcode, response[response.length - 5]);
            byte[] body = new byte[ByteBuffer.wrap(response, response.length - 4, 4).getInt()];
            in.readFully(body);
            assertEquals(ExceptionCode.PROTOCOL_ERROR.value, ByteBuffer.wrap(body).getInt());
            try
            {
                assertEquals(-1, in.read());
            }
            catch (SocketException e)
            {
                // the server closes connections with SO_LINGER 0
            }
        }
    }

    private static byte[] toBytes(Envelope envelope)
    {
        ByteBuf buf = Unpooled.wrappedBuffer(envelope.encodeHeader(), envelope.body);
        try
        {
            return ByteBufUtil.getBytes(buf);
        }
        finally
        {
            buf.release();
        }
    }

    private void runTest(ServerConfigurator configurator,
                         Codec codec,
                         int messageCount,
                         IntFunction<Envelope> envelopeProvider,
                         Predicate<Envelope.Header> responseMatcher,
                         LongConsumer allocationVerifier)
    {
        runTest(configurator, codec, messageCount, envelopeProvider, Client::sendThroughFlusher, responseMatcher, allocationVerifier);
    }

    private void runTest(ServerConfigurator configurator,
                         Codec codec,
                         int messageCount,
                         IntFunction<Envelope> envelopeProvider,
                         BiConsumer<Client, List<Envelope>> sender,
                         Predicate<Envelope.Header> responseMatcher,
                         LongConsumer allocationVerifier)
    {
        Server server = server(configurator);
        Client client = new Client(codec, messageCount);
        try
        {
            server.start();
            client.connect(address, port);
            assertTrue(configurator.waitUntilReady());

            List<Envelope> envelopes = new ArrayList<>();
            for (int i = 0; i < messageCount; i++)
                envelopes.add(envelopeProvider.apply(i));
            sender.accept(client, envelopes);

            long totalBytes = client.sendSize;

            // verify that all messages went through the pipeline & our test message consumer
            client.awaitResponses();
            Envelope response;
            while ((response = client.pollResponses()) != null)
            {
                response.release();
                assertThat(response.header).matches(responseMatcher);
            }

            // verify that we did have to acquire some resources from the global/endpoint reserves
            allocationVerifier.accept(totalBytes);
        }
        catch (Throwable t)
        {
            logger.error("Unexpected error", t);
            fail();
        }
        finally
        {
            client.stop();
            server.stop();
        }
    }

    private void testFrameCorruption(int messageCount,
                                     Codec codec,
                                     IntFunction<Envelope> envelopeProvider,
                                     Function<ByteBuf, ByteBuf> transform,
                                     long expectedBytesAllocated,
                                     Predicate<ErrorMessage> errorPredicate)
    {
        testFrameCorruption(messageCount, codec, envelopeProvider, transform, expectedBytesAllocated, new FixedDecoder(), errorPredicate);
    }

    private void testFrameCorruption(int messageCount,
                                     Codec codec,
                                     IntFunction<Envelope> envelopeProvider,
                                     Function<ByteBuf, ByteBuf> transform,
                                     long expectedBytesAllocated,
                                     FixedDecoder requestDecoder,
                                     Predicate<ErrorMessage> errorPredicate)
    {
        testFrameCorruption(messageCount, messageCount, codec, envelopeProvider, transform, expectedBytesAllocated, requestDecoder,
                            Client::sendThroughFlusher, errorPredicate);
    }

    private void testFrameCorruption(int messageCount,
                                     int expectedResponses,
                                     Codec codec,
                                     IntFunction<Envelope> envelopeProvider,
                                     Function<ByteBuf, ByteBuf> transform,
                                     long expectedBytesAllocated,
                                     FixedDecoder requestDecoder,
                                     BiConsumer<Client, List<Envelope>> sender,
                                     Predicate<ErrorMessage> errorPredicate)
    {
        AllocationObserver observer = new AllocationObserver(false);
        InboundProxyHandler.Controller controller = new InboundProxyHandler.Controller();

        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withAllocationObserver(observer)
                                                            .withProxyController(controller)
                                                            .withDecoder(requestDecoder)
                                                            .build();
        Server server = server(configurator);
        Client client = new Client(codec, expectedResponses);
        server.start();
        try
        {
            client.connect(address, port);
            assertTrue(client.isConnected());

            // Only install the transform after protocol negotiation is complete
            controller.withPayloadTransform(transform);

            List<Envelope> envelopes = new ArrayList<>();
            for (int i = 0; i < messageCount; i++)
                envelopes.add(envelopeProvider.apply(i));
            sender.accept(client, envelopes);

            client.awaitResponses();
            // Client has disconnected
            assertTrue(client.channel.closeFuture().await(10, TimeUnit.SECONDS));
            // But before it did, it sent an error response
            Envelope received = client.inboundMessages.poll();
            assertNotNull(received);
            Message.Response response = Message.responseDecoder().decode(client.channel, received);
            assertEquals(Message.Type.ERROR, response.type);
            assertTrue(errorPredicate.test((ErrorMessage) response));

            // the server closed the connection and released its resources
            assertTrue(observer.handlerClosed.await(10, TimeUnit.SECONDS));
            observer.verifier().accept(expectedBytesAllocated);
        }
        catch (Exception e)
        {
            logger.error("Unexpected error", e);
            fail();
        }
        finally
        {
            server.stop();
        }
    }

    private Server server(ServerConfigurator configurator)
    {
        Server server = new Server.Builder().withHost(address)
                                  .withPort(port)
                                  .withPipelineConfigurator(configurator)
                                  .build();
        ClientMetrics.instance.init(server);
        return server;
    }

    // Sends a whole request in a single frame not marked self-contained, then closes the server's side of the
    // connection once the request has completed
    private Consumer<Client> sendInUncontainedFrameThenClose(HoldingConsumer consumer, Predicate<Client> completed)
    {
        return client -> {
            sendInUncontainedFrame(client, randomEnvelope(2, Message.Type.OPTIONS, 500, 500));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> completed.test(client));
            consumer.channel.eventLoop().execute(consumer.channel::close);
        };
    }

    // Sends the whole envelope in a single frame that is not marked self-contained, as a misbehaving client may
    private static void sendInUncontainedFrame(Client client, Envelope envelope)
    {
        FrameEncoder.Payload payload = client.codec.encoder.allocator().allocate(false, CQLMessageHandler.envelopeSize(envelope.header));
        envelope.encodeInto(payload.buffer);
        envelope.release();
        payload.finish();
        client.channel.writeAndFlush(payload).syncUninterruptibly();
    }

    /**
     * Sends a request whose capacity stays acquired, then a multi-frame request whose bytes the server receives
     * through the given transform. Once the server has closed the connection, checks that the endpoint reserve
     * holds exactly the first request's bytes, and returns the errors the client received.
     */
    private Queue<ErrorMessage> sendLargeMessageWhileHoldingRequest(HoldingConsumer consumer,
                                                                    AllocationObserver observer,
                                                                    Runnable beforeLargeMessage,
                                                                    int largeMessageSize,
                                                                    Function<ByteBuf, ByteBuf> transform) throws Exception
    {
        return sendWhileHoldingRequest(consumer, observer, beforeLargeMessage, transform,
                                       client -> client.send(randomEnvelope(2, Message.Type.OPTIONS, largeMessageSize, largeMessageSize)));
    }

    /**
     * Sends a request whose capacity stays acquired, then sends with the given sender, the bytes of which the server
     * receives through the given transform. Once the server has closed the connection, checks that the endpoint
     * reserve holds exactly the first request's bytes, and returns the errors the client received.
     */
    private Queue<ErrorMessage> sendWhileHoldingRequest(HoldingConsumer consumer,
                                                        AllocationObserver observer,
                                                        Runnable beforeSend,
                                                        Function<ByteBuf, ByteBuf> transform,
                                                        Consumer<Client> sender) throws Exception
    {
        InboundProxyHandler.Controller controller = new InboundProxyHandler.Controller();
        ServerConfigurator configurator = ServerConfigurator.builder()
                                                            .withConsumer(consumer)
                                                            .withAllocationObserver(observer)
                                                            .withProxyController(controller)
                                                            .withDecoder(new FixedDecoder())
                                                            .build();
        Server server = server(configurator);
        Client client = new Client(Codec.crc(alloc), 0);
        server.start();
        long endpointLimit = -1;
        try
        {
            Map<String, String> options = new HashMap<>();
            options.put(StartupMessage.CQL_VERSION, QueryProcessor.CQL_VERSION.toString());
            options.put(StartupMessage.THROW_ON_OVERLOAD, "1");
            client.connect(address, port, options);

            client.send(randomEnvelope(1, Message.Type.OPTIONS, HELD_REQUEST_SIZE, HELD_REQUEST_SIZE));
            Awaitility.await().atMost(10, TimeUnit.SECONDS).until(() -> consumer.held != null);
            endpointLimit = observer.endpoint.limit();
            assertThat(observer.endpoint.using()).isEqualTo(HELD_REQUEST_SIZE);

            beforeSend.run();
            controller.withPayloadTransform(transform);
            sender.accept(client);
            assertTrue(observer.handlerClosed.await(10, TimeUnit.SECONDS));
            assertThat(observer.endpoint.using()).isEqualTo(HELD_REQUEST_SIZE);

            assertTrue(client.channel.closeFuture().await(10, TimeUnit.SECONDS));
            Queue<ErrorMessage> errors = new LinkedBlockingQueue<>();
            Envelope received;
            while ((received = client.pollResponses()) != null)
            {
                errors.add((ErrorMessage) Message.responseDecoder().decode(client.channel, received));
                received.release();
            }
            return errors;
        }
        finally
        {
            if (consumer.held != null)
                consumer.held.release();
            if (endpointLimit >= 0)
                observer.endpoint.setLimit(endpointLimit);
            client.stop();
            server.stop();
        }
    }

    private Envelope randomEnvelope(int streamId, Message.Type type)
    {
        return randomEnvelope(streamId, type, 100, 1024);
    }

    private Envelope randomEnvelope(int streamId, Message.Type type, int minSize, int maxSize)
    {
        byte[] bytes = randomishBytes(random, minSize, maxSize);
        return Envelope.create(type,
                               streamId,
                               ProtocolVersion.V5,
                               Envelope.Header.Flag.add(Envelope.Header.Flag.none(), Envelope.Header.Flag.USE_BETA),
                               Unpooled.wrappedBuffer(bytes));
    }

    private IntFunction<Envelope> mutatedEnvelopeProvider(IntPredicate streamIdMatcher, Consumer<ByteBuffer> headerMutator)
    {
        return mutatedEnvelopeProvider(streamIdMatcher, headerMutator, 100, 1024);
    }

    private IntFunction<Envelope> mutatedEnvelopeProvider(IntPredicate streamIdMatcher, Consumer<ByteBuffer> headerMutator, int minSize, int maxSize)
    {
        // enables tests to mutate Envelope headers as they're serialized into a Frame
        // payload. For instance, a test may modify the header length or set the opcode
        // to something invalid to simulate a buggy client. Frame level CRCs will remain
        // valid, so this can be used to exercise the CQL encoding layer.
        return (i) -> new MutableEnvelope(randomEnvelope(i, Message.Type.OPTIONS, minSize, maxSize))
        {
            @Override
            Consumer<ByteBuffer> headerTransform()
            {
                if (streamIdMatcher.test(i))
                    return headerMutator;

                return super.headerTransform();
            }
        };
    }

    private IntFunction<Envelope> incompleteHeaderEnvelopeProvider(int bodySize)
    {
        // the frame of the envelope ends 4 bytes into its header
        return (i) -> new MutableEnvelope(randomEnvelope(i, Message.Type.OPTIONS, bodySize, bodySize))
        {
            @Override
            public void encodeHeaderInto(ByteBuffer buf)
            {
                ByteBuffer header = ByteBuffer.allocate(Envelope.Header.LENGTH);
                super.encodeHeaderInto(header);
                buf.put(header.array(), 0, 4);
                body.skipBytes(body.readableBytes());
            }
        };
    }

    private void flipBit(ByteBuf buf, int index)
    {
        buf.setByte(index, buf.getByte(index) ^ (1 << 4));
    }

    private static class StallingOutboundHandler extends ChannelOutboundHandlerAdapter
    {
        volatile ChannelPromise writePromise;

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
        {
            // Capture the write but neither complete nor forward it: simulates a socket that cannot drain
            // synchronously. The handler's own finally releases the payload, so we don't touch msg.
            writePromise = promise;
        }
    }

    private static class FailingOutboundHandler extends ChannelOutboundHandlerAdapter
    {
        final List<Message.Type> written = new ArrayList<>();

        @Override
        public void write(ChannelHandlerContext ctx, Object msg, ChannelPromise promise)
        {
            Envelope envelope = (Envelope) msg;
            written.add(envelope.header.type);
            envelope.release();
            promise.setFailure(new IOException("write failed"));
        }
    }

    private static class MutableEnvelope extends Envelope
    {
        public MutableEnvelope(Envelope source)
        {
            super(source.header, source.body);
        }

        Consumer<ByteBuffer> headerTransform()
        {
            return byteBuffer -> {};
        }

        @Override
        public void encodeHeaderInto(ByteBuffer buf)
        {
            int before = buf.position();
            super.encodeHeaderInto(buf);
            int after = buf.position();

            // slice the output buffer to get another
            // which shares the same backing bytes but
            // is limited to the size of an Envelope.Header
            buf.position(before);
            ByteBuffer slice = buf.slice();
            slice.limit(after - before);
            buf.position(after);

            // Apply the transformation to the header bytes
            headerTransform().accept(slice);
        }
    }

    // Every CQL Envelope received will be parsed as an OptionsMessage, which is trivial to execute
    // on the server. This means we can randomise the actual content of the CQL messages to test
    // resource allocation/release (which is based purely on request size), without having to
    // worry about processing of the actual messages.
    static class FixedDecoder extends Message.Decoder<Message.Request>
    {
        IntPredicate isErrorStream;
        ProtocolException error;

        FixedDecoder()
        {
           this(i -> false, null);
        }

        FixedDecoder(IntPredicate isErrorStream, ProtocolException error)
        {
           this.isErrorStream = isErrorStream;
           this.error = error;
        }

        Message.Request decode(Channel channel, Envelope source)
        {
            if (isErrorStream.test(source.header.streamId))
                throw error;

            Message.Request request = new OptionsMessage();
            request.setSource(source);
            Connection connection = channel.attr(Connection.attributeKey).get();
            request.attach(connection);

            return request;
        }
    }

    // A simple consumer which "serves" a static response and employs a naive flusher
    static class TestConsumer implements MessageConsumer<Message.Request>
    {
        final Message.Response fixedResponse;
        final Envelope responseTemplate;
        final FrameEncoder frameEncoder;
        SimpleClient.SimpleFlusher flusher;

        TestConsumer(Message.Response fixedResponse, FrameEncoder frameEncoder)
        {
            this.fixedResponse = fixedResponse;
            this.responseTemplate = fixedResponse.encode(ProtocolVersion.V5, 0);
            this.frameEncoder = frameEncoder;
        }

        public <P> void dispatch(Channel channel, Message.Request message, Dispatcher.FlushItemConverter<P> toFlushItem, P param, Overload backpressure)
        {
            if (flusher == null)
                flusher = new SimpleClient.SimpleFlusher(frameEncoder);

            Envelope response = Envelope.create(responseTemplate.header.type,
                                                message.getSource().header.streamId,
                                                ProtocolVersion.V5,
                                                responseTemplate.header.flags,
                                                responseTemplate.body.copy());
            flusher.enqueue(response);
            // Schedule the proto-flusher to collate any messages to be served
            // and flush them to the outbound pipeline
            flusher.schedule(channel.pipeline().lastContext());
            // this simulates the release of the allocated resources that a real flusher would do
            Flusher.FlushItem.Framed item = (Flusher.FlushItem.Framed)toFlushItem.toFlushItem(param, channel, message, fixedResponse);
            item.release();
        }

        @Override
        public boolean hasQueueCapacity()
        {
            return true;
        }
    }

    // Keeps the capacity of the first request it dispatches acquired until the test releases the held flush item,
    // and releases that of any later request at once, as flushing its response would
    static class HoldingConsumer implements MessageConsumer<Message.Request>
    {
        volatile Channel channel;
        volatile Flusher.FlushItem.Framed held;
        volatile boolean hasQueueCapacity = true;
        final AtomicLong dispatched = new AtomicLong();

        public <P> void dispatch(Channel channel, Message.Request message, Dispatcher.FlushItemConverter<P> toFlushItem, P param, Overload backpressure)
        {
            this.channel = channel;
            Flusher.FlushItem.Framed item = (Flusher.FlushItem.Framed) toFlushItem.toFlushItem(param, channel, message, new ResultMessage.Void());
            if (held == null)
                held = item;
            else
                item.release();
            dispatched.incrementAndGet();
        }

        @Override
        public boolean hasQueueCapacity()
        {
            return hasQueueCapacity;
        }
    }

    static class ServerConfigurator extends PipelineConfigurator
    {
        private final Condition pipelineReady = newOneTimeCondition();
        private final MessageConsumer<Message.Request> consumer;
        private final AllocationObserver allocationObserver;
        private final Message.Decoder<Message.Request> decoder;
        private final InboundProxyHandler.Controller proxyController;
        private final NonBlockingRateLimiter requestRateLimiter;
        private volatile Channel channel;

        public ServerConfigurator(Builder builder)
        {
            super(NativeTransportService.useEpoll(), false, false, UNENCRYPTED);
            this.consumer = builder.consumer;
            this.decoder = builder.decoder;
            this.allocationObserver = builder.observer;
            this.proxyController = builder.proxyController;
            this.requestRateLimiter = builder.requestRateLimiter;
        }

        static Builder builder()
        {
            return new Builder();
        }

        static class Builder
        {
           MessageConsumer<Message.Request> consumer;
           AllocationObserver observer;
           Message.Decoder<Message.Request> decoder;
           InboundProxyHandler.Controller proxyController;
           NonBlockingRateLimiter requestRateLimiter = NO_OP_LIMITER;

           Builder withConsumer(MessageConsumer<Message.Request> consumer)
           {
               this.consumer = consumer;
               return this;
           }

           Builder withDecoder(Message.Decoder<Message.Request> decoder)
           {
               this.decoder = decoder;
               return this;
           }

           Builder withAllocationObserver(AllocationObserver observer)
           {
               this.observer = observer;
               return this;
           }

           Builder withProxyController(InboundProxyHandler.Controller proxyController)
           {
               this.proxyController = proxyController;
               return this;
           }

           Builder withRequestRateLimiter(NonBlockingRateLimiter requestRateLimiter)
           {
               this.requestRateLimiter = requestRateLimiter;
               return this;
           }

           ServerConfigurator build()
           {
               return new ServerConfigurator(this);
           }
        }

        protected Message.Decoder<Message.Request> messageDecoder()
        {
            return decoder == null ? super.messageDecoder() : decoder;
        }

        protected void onInitialPipelineReady(ChannelPipeline pipeline)
        {
            if (proxyController != null)
            {
                InboundProxyHandler proxy = new InboundProxyHandler(proxyController);
                pipeline.addFirst("PROXY", proxy);
            }
        }

        protected void onNegotiationComplete(ChannelPipeline pipeline)
        {
            channel = pipeline.channel();
            pipelineReady.signalAll();
        }

        private boolean waitUntilReady() throws InterruptedException
        {
            return pipelineReady.await(10, TimeUnit.SECONDS);
        }

        protected ClientResourceLimits.ResourceProvider resourceProvider(ClientResourceLimits.Allocator limits)
        {
            final ClientResourceLimits.ResourceProvider.Default delegate =
                new ClientResourceLimits.ResourceProvider.Default(limits);

            if (null == allocationObserver)
                return delegate;

            return new ClientResourceLimits.ResourceProvider()
            {
                public ResourceLimits.Limit globalLimit()
                {
                    return allocationObserver.global(delegate.globalLimit());
                }

                public AbstractMessageHandler.WaitQueue globalWaitQueue()
                {
                    return delegate.globalWaitQueue();
                }

                public ResourceLimits.Limit endpointLimit()
                {
                    return allocationObserver.endpoint(delegate.endpointLimit());
                }

                public AbstractMessageHandler.WaitQueue endpointWaitQueue()
                {
                    return delegate.endpointWaitQueue();
                }

                @Override
                public NonBlockingRateLimiter requestRateLimiter()
                {
                    return requestRateLimiter;
                }
                
                public void release()
                {
                    delegate.release();
                    allocationObserver.handlerClosed.countDown();
                }
            };
        }

        protected MessageConsumer<Message.Request> messageConsumer()
        {
            return consumer == null ? super.messageConsumer() : consumer;
        }
    }

    static class AllocationObserver
    {
        volatile InstrumentedLimit endpoint;
        volatile InstrumentedLimit global;
        final CountDownLatch handlerClosed = new CountDownLatch(1);

        final boolean strict;

        AllocationObserver()
        {
            this(true);
        }

        AllocationObserver(boolean strict)
        {
            this.strict = strict;
        }

        long endpointAllocationTotal()
        {
            return endpoint == null ? 0 : endpoint.totalAllocated.get();
        }

        long endpointReleaseTotal()
        {
            return endpoint == null ? 0 : endpoint.totalReleased.get();
        }

        long globalAllocationTotal()
        {
            return global == null ? 0 : global.totalAllocated.get();
        }

        long globalReleaseTotal()
        {
            return global == null ? 0 : global.totalReleased.get();
        }

        synchronized InstrumentedLimit endpoint(ResourceLimits.Limit delegate)
        {
            if (endpoint == null)
                endpoint = new InstrumentedLimit(delegate);
            return endpoint;
        }

        synchronized InstrumentedLimit global(ResourceLimits.Limit delegate)
        {
            if (global == null)
                global = new InstrumentedLimit(delegate);
            return global;
        }

        LongConsumer verifier()
        {
            return totalBytes -> {
                // if strict mode (the default), verify that we did have to acquire the expected resources
                // from the global/endpoint reserves and that we released the same amount. If any errors
                // were encountered before allocation (i.e. decoding Envelope headers), the message bytes
                // are never allocated (and so neither are they released).
                if (strict)
                {
                    assertThat(endpointAllocationTotal()).isEqualTo(totalBytes);
                    assertThat(globalAllocationTotal()).isEqualTo(totalBytes);
                    // and that we released it all
                    assertThat(endpointReleaseTotal()).isEqualTo(totalBytes);
                    assertThat(globalReleaseTotal()).isEqualTo(totalBytes);
                }
                // assert that we definitely have no outstanding resources acquired from the reserves
                ClientResourceLimits.Allocator tracker =
                    ClientResourceLimits.getAllocatorForEndpoint(FBUtilities.getJustLocalAddress());
                assertThat(tracker.endpointUsing()).isEqualTo(0);
                assertThat(tracker.globallyUsing()).isEqualTo(0);
            };
        }
    }

    static class InstrumentedLimit extends DelegatingLimit
    {
        AtomicLong totalAllocated = new AtomicLong(0);
        AtomicLong totalReleased = new AtomicLong(0);

        InstrumentedLimit(ResourceLimits.Limit wrapped)
        {
            super(wrapped);
        }

        public boolean tryAllocate(long amount)
        {
            totalAllocated.addAndGet(amount);
            return super.tryAllocate(amount);
        }

        public ResourceLimits.Outcome release(long amount)
        {
            totalReleased.addAndGet(amount);
            return super.release(amount);
        }
    }

    static class DelegatingLimit implements ResourceLimits.Limit
    {
        private final ResourceLimits.Limit wrapped;

        DelegatingLimit(ResourceLimits.Limit wrapped)
        {
            this.wrapped = wrapped;
        }

        public long limit()
        {
            return wrapped.limit();
        }

        public long setLimit(long newLimit)
        {
            return wrapped.setLimit(newLimit);
        }

        public long remaining()
        {
            return wrapped.remaining();
        }

        public long using()
        {
            return wrapped.using();
        }

        public boolean tryAllocate(long amount)
        {
            return wrapped.tryAllocate(amount);
        }

        public void allocate(long amount)
        {
            wrapped.allocate(amount);
        }

        public ResourceLimits.Outcome release(long amount)
        {
            return wrapped.release(amount);
        }
    }

    static class Codec
    {
        final FrameEncoder encoder;
        final FrameDecoder decoder;
        Codec(FrameEncoder encoder, FrameDecoder decoder)
        {
            this.encoder = encoder;
            this.decoder = decoder;
        }

        static Codec lz4(BufferPoolAllocator alloc)
        {
            return new Codec(FrameEncoderLZ4.fastInstance, FrameDecoderLZ4.fast(alloc));
        }

        static Codec crc(BufferPoolAllocator alloc)
        {
            return new Codec(FrameEncoderCrc.instance, new FrameDecoderCrc(alloc));
        }
    }

    /**
     * Simple adaptor to plug CQL message encoding into pre-V5 pipelines
     */
    @ChannelHandler.Sharable
    public static class ProtocolEncoder extends MessageToMessageEncoder<Message>
    {
        public static final ProtocolEncoder instance = new ProtocolEncoder();
        private ProtocolEncoder(){}
        public void encode(ChannelHandlerContext ctx, Message source, List<Object> results)
        {
            ProtocolVersion version = getConnectionVersion(ctx);
            results.add(source.encode(version, 0));
        }
    }

    static class Client
    {
        private final Codec codec;
        private Channel channel;
        final int expectedResponses;
        final CountDownLatch responsesReceived;
        private volatile boolean connected = false;

        final Queue<Envelope> inboundMessages = new LinkedBlockingQueue<>();
        long sendSize = 0;
        SimpleClient.SimpleFlusher flusher;
        ErrorMessage connectionError;
        int connectionErrorStreamId = -1;
        Throwable disconnectionError;

        Client(Codec codec, int expectedResponses)
        {
            this.codec = codec;
            this.expectedResponses = expectedResponses;
            this.responsesReceived = new CountDownLatch(expectedResponses);
            flusher = new SimpleClient.SimpleFlusher(codec.encoder);
        }

        private void connect(InetAddress address, int port) throws IOException, InterruptedException
        {
            Map<String, String> options = new HashMap<>();
            options.put(StartupMessage.CQL_VERSION, QueryProcessor.CQL_VERSION.toString());

            if (codec.encoder instanceof FrameEncoderLZ4)
                options.put(StartupMessage.COMPRESSION, "LZ4");

            connect(address, port, options);
        }

        private void connect(InetAddress address, int port, Map<String, String> options) throws IOException, InterruptedException        {
            final CountDownLatch ready = new CountDownLatch(1);
            Bootstrap bootstrap = new Bootstrap()
                                    .group(new MultiThreadIoEventLoopGroup(0, new NamedThreadFactory("TEST-CLIENT"), NioIoHandler.newFactory()))
                                    .channel(io.netty.channel.socket.nio.NioSocketChannel.class)
                                    .option(ChannelOption.TCP_NODELAY, true)
                                    // a write failing after the server closed the connection doesn't close the
                                    // channel before it reads the responses sent before the close
                                    .option(ChannelOption.AUTO_CLOSE, false);
            bootstrap.handler(new ChannelInitializer<Channel>()
            {
                protected void initChannel(Channel channel) throws Exception
                {
                    BufferPoolAllocator allocator = GlobalBufferPoolAllocator.instance;
                    channel.config().setOption(ChannelOption.ALLOCATOR, allocator);
                    ChannelPipeline pipeline = channel.pipeline();
                    // Outbound handlers to enable us to send the initial STARTUP
                    pipeline.addLast("envelopeEncoder", Envelope.Encoder.instance);
                    pipeline.addLast("messageEncoder", ProtocolEncoder.instance);
                    pipeline.addLast("envelopeDecoder", new Envelope.Decoder());
                    // Inbound handler to perform the handshake & modify the pipeline on receipt of a READY
                    pipeline.addLast("handshake", new MessageToMessageDecoder<Envelope>()
                    {
                        final Envelope.Decoder decoder = new Envelope.Decoder();
                        protected void decode(ChannelHandlerContext ctx, Envelope msg, List<Object> out) throws Exception
                        {
                            // Handle ERROR responses during initial connection and protocol negotiation
                            if ( msg.header.type == Message.Type.ERROR)
                            {
                                connectionErrorStreamId = msg.header.streamId;
                                connectionError = (ErrorMessage)Message.responseDecoder()
                                                                       .decode(ctx.channel(), msg);

                                msg.release();
                                logger.info("ERROR");
                                stop();
                                ready.countDown();
                                return;
                            }

                            // As soon as we receive a READY (or AUTHENTICATE) message, modify the pipeline
                            assert msg.header.type == (DatabaseDescriptor.getAuthenticator().requireAuthentication()
                                                       ? Message.Type.AUTHENTICATE : Message.Type.READY);
                            msg.release();

                            // just split the messaging into cql messages and stash them for verification
                            FrameDecoder.FrameProcessor processor =  frame -> {
                                if (frame instanceof FrameDecoder.IntactFrame)
                                {
                                    ByteBuffer bytes = ((FrameDecoder.IntactFrame)frame).contents.get();
                                    while(bytes.hasRemaining())
                                    {
                                        ByteBuf buffer = Unpooled.wrappedBuffer(bytes);
                                        try
                                        {
                                            inboundMessages.add(decoder.decode(buffer));
                                            responsesReceived.countDown();
                                        }

                                        catch (Exception e)
                                        {
                                            throw new IOException(e);
                                        }
                                        bytes.position(bytes.position() + buffer.readerIndex());
                                    }
                                }
                                return true;
                            };

                            // for testing purposes, don't actually encode CQL messages,
                            // we supply messaging frames directly to this client
                            channel.pipeline().remove("envelopeEncoder");
                            channel.pipeline().remove("messageEncoder");
                            channel.pipeline().remove("envelopeDecoder");

                            // replace this handshake handler with an inbound message frame decoder
                            channel.pipeline().replace(this, "frameDecoder", codec.decoder);
                            // add an outbound message frame encoder
                            channel.pipeline().addLast("frameEncoder", codec.encoder);
                            channel.pipeline().addLast("errorHandler", new ChannelInboundHandlerAdapter()
                            {
                                @Override
                                public void exceptionCaught(final ChannelHandlerContext ctx, Throwable cause) throws Exception
                                {
                                    if (cause instanceof IOException)
                                    {
                                        connected = false;
                                        disconnectionError = cause;
                                    }
                                }
                            });
                            codec.decoder.activate(processor);
                            connected = true;
                            // Schedule the proto-flusher to collate any messages that have been
                            // written, via enqueue(Envelope message), and flush them to the outbound pipeline
                            flusher.schedule(channel.pipeline().lastContext());
                            ready.countDown();
                        }

                        @Override
                        public void channelInactive(ChannelHandlerContext ctx)
                        {
                            // If the server closes the connection during negotiation (e.g. an unroutable
                            // protocol error that cannot be answered with a stream id), unblock connect()
                            // so the test observes the disconnection rather than hanging for a READY/ERROR.
                            connected = false;
                            ready.countDown();
                            ctx.fireChannelInactive();
                        }
                    });
                }
            });

            ChannelFuture future = bootstrap.connect(address, port);

            // Wait until the connection attempt succeeds or fails.
            channel = future.awaitUninterruptibly().channel();
            if (!future.isSuccess())
            {
                bootstrap.group().shutdownGracefully();
                throw new IOException("Connection Error", future.cause());
            }

            // Send an initial STARTUP message to kick off the handshake with the server
            Connection connection = new Connection(channel, ProtocolVersion.V5, new NoOpTracker());
            channel.attr(Connection.attributeKey).set(connection);
            channel.writeAndFlush(new StartupMessage(options)).sync();

            if (!ready.await(10, TimeUnit.SECONDS))
                throw new RuntimeException("Failed to establish client connection in 10s");
        }

        void send(Envelope request)
        {
            flusher.enqueue(request);
            sendSize += request.header.bodySizeInBytes;
        }

        void sendThroughFlusher(List<Envelope> requests)
        {
            requests.forEach(this::send);
            awaitFlushed();
        }

        void sendInOneFrame(List<Envelope> requests)
        {
            int size = 0;
            for (Envelope request : requests)
                size += CQLMessageHandler.envelopeSize(request.header);
            FrameEncoder.Payload payload = codec.encoder.allocator().allocate(true, size);
            for (Envelope request : requests)
            {
                request.encodeInto(payload.buffer);
                request.release();
                sendSize += request.header.bodySizeInBytes;
            }
            payload.finish();
            channel.writeAndFlush(payload);
        }

        void sendFramePerEnvelopeInOneWrite(List<Envelope> requests)
        {
            sendFramePerEnvelopeInOneWrite(requests, true);
        }

        void sendFramePerEnvelopeInOneWrite(List<Envelope> requests, boolean selfContained)
        {
            for (Envelope request : requests)
            {
                FrameEncoder.Payload payload = codec.encoder.allocator().allocate(selfContained, CQLMessageHandler.envelopeSize(request.header));
                request.encodeInto(payload.buffer);
                payload.finish();
                request.release();
                channel.write(payload);
                sendSize += request.header.bodySizeInBytes;
            }
            channel.flush();
        }

        private void awaitResponses() throws InterruptedException
        {
            assertTrue(responsesReceived.await(10, TimeUnit.SECONDS));
        }

        private void awaitFlushed()
        {
            int lastSize = flusher.outbound.size();
            long lastUpdate = System.currentTimeMillis();
            while (!flusher.outbound.isEmpty())
            {
                int newSize = flusher.outbound.size();
                if (newSize < lastSize)
                {
                    lastSize = newSize;
                    lastUpdate = System.currentTimeMillis();
                }
                else if (System.currentTimeMillis() - lastUpdate > 30000)
                {
                    throw new RuntimeException("Timeout");
                }
                logger.info("Waiting for flush to complete - outbound queue size: {}", flusher.outbound.size());
                Uninterruptibles.sleepUninterruptibly(500, TimeUnit.MILLISECONDS);
            }
        }

        private boolean isConnected()
        {
            return connected;
        }

        private ErrorMessage getConnectionError()
        {
            return connectionError;
        }

        private Envelope pollResponses()
        {
            return inboundMessages.poll();
        }

        private void stop()
        {
            if (channel != null && channel.isOpen())
                channel.close().awaitUninterruptibly();

            flusher.releaseAll();

            Envelope f;
            while ((f = inboundMessages.poll()) != null)
                f.release();
        }
    }

    private static class NoOpTracker implements Connection.Tracker
    {
        public void addConnection(Channel ch, Connection connection) {}

        public boolean isRunning()
        {
            return true;
        }
    }
}
