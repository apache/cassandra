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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import com.google.common.primitives.Ints;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.OversizedCQLMessageException;
import org.apache.cassandra.metrics.ClientMessageSizeMetrics;
import org.apache.cassandra.metrics.ClientMetrics;
import org.apache.cassandra.net.AbstractMessageHandler;
import org.apache.cassandra.net.FrameDecoder;
import org.apache.cassandra.net.FrameDecoder.IntactFrame;
import org.apache.cassandra.net.FrameEncoder;
import org.apache.cassandra.net.ResourceLimits;
import org.apache.cassandra.net.ResourceLimits.Limit;
import org.apache.cassandra.net.ShareableBytes;
import org.apache.cassandra.transport.ClientResourceLimits.Overload;
import org.apache.cassandra.transport.Flusher.FlushItem.Framed;
import org.apache.cassandra.transport.messages.ErrorMessage;
import org.apache.cassandra.utils.NoSpamLogger;
import org.apache.cassandra.utils.concurrent.NonBlockingRateLimiter;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.Channel;

import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;

/**
 * Implementation of {@link AbstractMessageHandler} for processing CQL messages which comprise a {@link Message} wrapped
 * in an {@link Envelope}. This class is parameterized by a {@link Message} subtype, expected to be either
 * {@link Message.Request} or {@link Message.Response}. Most commonly, an instance for handling {@link Message.Request}
 * is created for each inbound CQL client connection.
 *
 * # Small vs large messages
 * Small messages are deserialized in place, and then handed off to a consumer for processing.
 * Large messages accumulate frames until all bytes for the envelope are received, then concatenate and deserialize the
 * frames on the event loop thread and pass them on to the same consumer.
 *
 * # Flow control (backpressure)
 * The size of an incoming message is explicit in the {@link Envelope.Header}.
 *
 * By default, every connection has 1MiB of exlusive permits available before needing to access the per-endpoint
 * and global reserves. By default, those reserves are sized proportionally to the heap - 2.5% of heap per-endpoint
 * and a 10% for the global reserve.
 *
 * Permits are held while CQL messages are processed and released after the response has been encoded into the
 * buffers of the response frame.
 *
 * A connection level option (THROW_ON_OVERLOAD) allows clients to choose the backpressure strategy when a connection
 * has exceeded the maximum number of allowed permits. The choices are to either pause reads from the incoming socket
 * and allow TCP backpressure to do the work, or to throw an explict exception and rely on the client to back off.
 */
public class CQLMessageHandler<M extends Message> extends AbstractMessageHandler implements Flusher.OnFlushCleanup<Envelope>
{
    private static final Logger logger = LoggerFactory.getLogger(CQLMessageHandler.class);
    private static final NoSpamLogger noSpamLogger = NoSpamLogger.getLogger(logger, 1L, TimeUnit.SECONDS);

    public static final int LARGE_MESSAGE_THRESHOLD = FrameEncoder.Payload.MAX_SIZE - 1;
    public static final TimeUnit RATE_LIMITER_DELAY_UNIT = TimeUnit.NANOSECONDS;

    static final String MULTI_FRAME_AUTH_ERROR_MESSAGE_PREFIX = "The connection is not yet in a valid state " +
                                                                "to process multi frame CQL Messages, usually this" +
                                                                "means that authentication is still pending. ";

    private final QueueBackpressure queueBackpressure;
    private final Envelope.Decoder envelopeDecoder;
    private final Message.Decoder<M> messageDecoder;
    private final FrameEncoder.PayloadAllocator payloadAllocator;
    private final MessageConsumer<M> dispatcher;
    private final ErrorHandler errorHandler;
    private final boolean throwOnOverload;
    private final ProtocolVersion version;
    private final NonBlockingRateLimiter requestRateLimiter;

    long channelPayloadBytesInFlight;
    private int consecutiveMessageErrors = 0;

    private final ServerConnection serverConnection;

    interface MessageConsumer<M extends Message>
    {
        <P> void dispatch(Channel channel, M message, Dispatcher.FlushItemConverter<P> toFlushItem, P param, Overload backpressure);
        boolean hasQueueCapacity();
    }

    interface ErrorHandler
    {
        void accept(Throwable error);
    }

    CQLMessageHandler(Channel channel,
                      ServerConnection serverConnection,
                      ProtocolVersion version,
                      FrameDecoder decoder,
                      Envelope.Decoder envelopeDecoder,
                      Message.Decoder<M> messageDecoder,
                      MessageConsumer<M> dispatcher,
                      FrameEncoder.PayloadAllocator payloadAllocator,
                      int queueCapacity,
                      QueueBackpressure queueBackpressure,
                      ClientResourceLimits.ResourceProvider resources,
                      OnHandlerClosed onClosed,
                      ErrorHandler errorHandler,
                      boolean throwOnOverload)
    {
        super(decoder,
              channel,
              LARGE_MESSAGE_THRESHOLD,
              queueCapacity,
              resources.endpointLimit(),
              resources.globalLimit(),
              resources.endpointWaitQueue(),
              resources.globalWaitQueue(),
              onClosed);
        this.serverConnection = serverConnection;
        this.envelopeDecoder    = envelopeDecoder;
        this.messageDecoder     = messageDecoder;
        this.payloadAllocator   = payloadAllocator;
        this.dispatcher         = dispatcher;
        this.queueBackpressure  = queueBackpressure;
        this.errorHandler       = errorHandler;
        this.throwOnOverload    = throwOnOverload;
        this.version            = version;
        this.requestRateLimiter = resources.requestRateLimiter();
    }

    @Override
    public boolean process(FrameDecoder.Frame frame) throws IOException
    {
        // new frame, clean slate for processing errors
        consecutiveMessageErrors = 0;
        return super.process(frame);
    }

    @Override
    protected void onConnectionUnpaused()
    {
        ClientMetrics.instance.unpauseConnection();
    }

    /**
     * Checks limits on bytes in flight and the request rate limiter (if enabled), then takes one of four actions:
     * 
     * 1.) If no limits are breached, process the request.
     * 2.) If a limit is breached, and the connection is configured to throw on overload, throw {@link OverloadedException}.
     * 3.) If the limit on bytes in flight is breached, and the connection is not configured to throw, return false
     *     without processing the request, which is processed once its capacity is regained.
     * 4.) If another limit is breached, and the connection is not configured to throw, process the request, and return
     *     false to let the {@link FrameDecoder} know it should stop processing frames.
     *
     * A request larger than native_transport_max_message_size is refused.
     *     
     * If the connection is configured to throw {@link OverloadedException}, requests that breach the rate limit are
     * not counted against that limit.
     * 
     * @return true if the {@link FrameDecoder} should continue to process incoming frames, and false if it should stop
     *         processing them, effectively applying backpressure to clients
     * 
     * @throws ErrorMessage.WrappedException with an {@link OverloadedException} if overload occurs and the 
     *         connection is configured to throw on overload
     */
    @Override
    protected boolean processOneContainedMessage(ShareableBytes bytes, Limit endpointReserve, Limit globalReserve)
    {
        ByteBuffer buf = bytes.get();
        Envelope.Decoder.HeaderExtractionResult extracted = envelopeDecoder.extractHeader(buf);
        if (!extracted.isSuccess())
            return handleProtocolException(extracted.error(), buf, extracted.streamId(), extracted.bodyLength());

        Envelope.Header header = extracted.header();
        if (header.bodySizeInBytes > buf.remaining() - Envelope.Header.LENGTH)
        {
            ProtocolException error = new ProtocolException(String.format("Invalid value for envelope header body length field: %d, the frame holds %d bytes of the body",
                                                                          header.bodySizeInBytes, buf.remaining() - Envelope.Header.LENGTH));
            return handleProtocolException(error, buf, header.streamId, header.bodySizeInBytes);
        }

        if (header.version != version)
        {
            ProtocolException error = new ProtocolException(String.format("Invalid message version. Got %s but previous" +
                                                                          "messages on this connection had version %s",
                                                                          header.version, version));
            return handleProtocolException(error, buf, header.streamId, header.bodySizeInBytes);
        }

        // max CQL message size defaults to 256mb, so should be safe to downcast
        int messageSize = Ints.checkedCast(header.bodySizeInBytes);
        // the limit is on requests; a client's handler, which has no server connection, receives responses
        if (serverConnection != null && messageSize > DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes())
        {
            ClientMetrics.instance.markRequestDiscarded();
            handleError(buildOversizedCQLMessageException(header.bodySizeInBytes), header);
            incrementReceivedMessageMetrics(messageSize);
            buf.position(buf.position() + Envelope.Header.LENGTH + messageSize);
            return true;
        }

        Overload backpressure = Overload.NONE;
        if (throwOnOverload)
        {
            if (!acquireCapacity(header, endpointReserve, globalReserve))
            {
                discardAndThrow(endpointReserve, globalReserve, buf, header, messageSize, Overload.BYTES_IN_FLIGHT);
                return true;
            }

            if (DatabaseDescriptor.getNativeTransportRateLimitingEnabled() && !requestRateLimiter.tryReserve())
                backpressure = Overload.REQUESTS;
            else if (!dispatcher.hasQueueCapacity())
                backpressure = Overload.QUEUE_TIME;

            if (backpressure != Overload.NONE)
            {
                // We've already allocated against the bytes-in-flight limits, so release those resources.
                release(header);
                discardAndThrow(endpointReserve, globalReserve, buf, header, messageSize, backpressure);
                return true;
            }
        }
        else
        {
            if (!acquireCapacityAndQueueOnFailure(header, endpointReserve, globalReserve))
            {
                // the message is within native_transport_max_message_size, which does not exceed either limit
                if (decoder.isActive())
                    ClientMetrics.instance.pauseConnection();
                return false;
            }

            long delay = -1;

            // Apply rate limiting, if enabled
            if (DatabaseDescriptor.getNativeTransportRateLimitingEnabled())
            {
                delay = requestRateLimiter.reserveAndGetDelay(RATE_LIMITER_DELAY_UNIT);

                if (delay > 0)
                    backpressure = Overload.REQUESTS;
            }

            // Check queue time, if enabled
            if (backpressure == Overload.NONE && !dispatcher.hasQueueCapacity())
            {
                delay = queueBackpressure.markAndGetDelay(RATE_LIMITER_DELAY_UNIT);

                if (delay > 0)
                    backpressure = Overload.QUEUE_TIME;
            }

            if (backpressure != Overload.NONE)
            {
                if (processRequestAndUpdateMetrics(bytes, header, messageSize, backpressure))
                {
                    if (decoder.isActive())
                        ClientMetrics.instance.pauseConnection();

                    if (delay > 0)
                    {
                        // Schedule a wakeup here if we process successfully. The connection should be closing otherwise.
                        scheduleConnectionWakeupTask(delay, RATE_LIMITER_DELAY_UNIT);
                    }
                }

                // If we triggered backpressure, make sure the caller stops processing frames after the request completes.
                return false;
            }
        }

        return processRequestAndUpdateMetrics(bytes, header, messageSize, Overload.NONE);
    }

    private boolean processRequestAndUpdateMetrics(ShareableBytes bytes, Envelope.Header header, int messageSize, Overload backpressure)
    {
        channelPayloadBytesInFlight += messageSize;
        incrementReceivedMessageMetrics(messageSize);
        return processRequest(composeRequest(header, bytes), backpressure);
    }

    private void discardAndThrow(Limit endpointReserve, Limit globalReserve, 
                                 ByteBuffer buf, Envelope.Header header, int messageSize,
                                 Overload overload)
    {
        ClientMetrics.instance.markRequestDiscarded();
        logOverload(endpointReserve, globalReserve, header, messageSize);

        OverloadedException exception = buildOverloadedException(endpointReserve, globalReserve, requestRateLimiter, overload);
        handleError(exception, header);

        // Don't stop processing incoming messages, as we rely on the client to apply
        // backpressure when it receives OverloadedException, but discard this message 
        // as we're responding with the overloaded error.
        incrementReceivedMessageMetrics(messageSize);
        buf.position(buf.position() + Envelope.Header.LENGTH + messageSize);
    }

    public static OverloadedException buildOverloadedException(Limit endpointReserve, Limit globalReserve, NonBlockingRateLimiter requestRateLimiter, Overload overload)
    {
        return buildOverloadedException(() -> String.format("Endpoint: %d/%d bytes, Global: %d/%d bytes.", endpointReserve.using(), endpointReserve.limit(),
                                                            globalReserve.using(), globalReserve.limit()),
                                        requestRateLimiter,
                                        overload);
    }
    public static OverloadedException buildOverloadedException(Supplier<String> endpointLimits, NonBlockingRateLimiter requestRateLimiter, Overload overload)
    {
        switch (overload)
        {
            case REQUESTS:
                return new OverloadedException(String.format("Request breached global limit of %d requests/second. Server is " +
                                                             "currently in an overloaded state and cannot accept more requests.",
                                                             requestRateLimiter.getRate()));
            case BYTES_IN_FLIGHT:
                return new OverloadedException(String.format("Request breached limit on bytes in flight. (%s)" +
                                                             "Server is currently in an overloaded state and cannot accept more requests.",
                                                             endpointLimits.get()));
            case QUEUE_TIME:
                return new OverloadedException(String.format("Request has spent over %s time of the maximum timeout %dms in the queue",
                                                             DatabaseDescriptor.getNativeTransportQueueMaxItemAgeThreshold(),
                                                             DatabaseDescriptor.getNativeTransportTimeout(TimeUnit.MILLISECONDS)));
            default:
                throw new IllegalArgumentException("Overload exception should not have been thrown with " + overload);

        }
    }

    private void logOverload(Limit endpointReserve, Limit globalReserve, Envelope.Header header, int messageSize)
    {
        if (logger.isTraceEnabled())
            logger.trace("Discarded request of size {} with {} bytes in flight on channel. Using {}/{} bytes of endpoint limit and {}/{} bytes of global limit. Global rate limiter: {} Header: {}",
                         messageSize, channelPayloadBytesInFlight,
                         endpointReserve.using(), endpointReserve.limit(), globalReserve.using(), globalReserve.limit(),
                         requestRateLimiter, header);
    }

    private boolean handleProtocolException(ProtocolException exception,
                                            ByteBuffer buf,
                                            int streamId,
                                            long expectedMessageLength)
    {
        // hard fail if either :
        //  * the expectedMessageLength is < 0 as we're unable to  skip the remainder
        //    of the Envelope and attempt to read the next one
        //  * the Envelope runs past the end of the frame, which holds whole Envelopes only
        //  * we hit a run of errors in the same frame. Some errors are recoverable
        //    as they have no effect on subsequent Envelopes, in which case we attempt
        //    to continue processing. If we start seeing consecutive errors we assume
        //    that this is not the case and that the entire remaining frame is garbage.
        //    It's possible here that we fail hard when we could potentially not do
        //    (e.g. every Envelope has an invalid opcode, but is otherwise semantically
        //    intact), but this is a trade off.
        if (expectedMessageLength < 0
            || expectedMessageLength > buf.remaining() - Envelope.Header.LENGTH
            || ++consecutiveMessageErrors > DatabaseDescriptor.getConsecutiveMessageErrorsThreshold())
        {
            // transform the exception to a fatal one so the exception handler closes the channel
            if (!exception.isFatal())
                exception = ProtocolException.toFatalException(exception);
            decoder.discard();
            handleError(exception, streamId);
            return false;
        }
        else
        {
            // exception should not be a fatal error or the exception handler will close the channel
            handleError(exception, streamId);
            // skip body
            buf.position(Math.min(buf.limit(), buf.position() + Envelope.Header.LENGTH + Ints.checkedCast(expectedMessageLength)));
            // continue processing frame
            return true;
        }
    }

    private void incrementReceivedMessageMetrics(int messageSize)
    {
        receivedCount++;
        receivedBytes += messageSize + Envelope.Header.LENGTH;
        ClientMessageSizeMetrics.bytesReceived.inc(messageSize + Envelope.Header.LENGTH);
        ClientMessageSizeMetrics.bytesReceivedPerRequest.update(messageSize + Envelope.Header.LENGTH);
    }

    private Envelope composeRequest(Envelope.Header header, ShareableBytes bytes)
    {
        // extract body
        ByteBuffer buf = bytes.get();
        int idx = buf.position() + Envelope.Header.LENGTH;
        final int end = idx + Ints.checkedCast(header.bodySizeInBytes);
        ByteBuf body = Unpooled.wrappedBuffer(buf); // buf.slice() is not needed: Unpooled.wrappedBuffer does ByteBuffer.slice inside
        body.readerIndex(Envelope.Header.LENGTH);
        body.retain();
        buf.position(end);
        return new Envelope(header, body);
    }

    protected boolean processRequest(Envelope request, Overload backpressure)
    {
        M message = null;
        try
        {
            message = messageDecoder.decode(channel, request);
            dispatcher.dispatch(channel, message, CQLMessageHandler::toFlushItem, this, backpressure);
            
            // sucessfully delivered a CQL message to the execution
            // stage, so reset the counter of consecutive errors
            consecutiveMessageErrors = 0;
            return true;
        }
        catch (Exception e)
        {
            if (message != null)
                request.release();

            boolean continueProcessing = true;

            // Indicate that an error was encountered. Initially, we can continue to
            // process the current frame, but if we keep catching errors, we assume that
            // the whole frame payload is no good, stop processing and close the connection.
            if(++consecutiveMessageErrors > DatabaseDescriptor.getConsecutiveMessageErrorsThreshold())
            {
                if (!(e instanceof ProtocolException))
                {
                    logger.debug("Error decoding CQL message", e);
                    e = new ProtocolException("Error encountered decoding CQL message: " + e.getMessage());
                }
                e = ProtocolException.toFatalException((ProtocolException) e);
                decoder.discard();
                continueProcessing = false;
            }
            handleErrorAndRelease(e, request.header);
            return continueProcessing;
        }
    }

    /**
     * For "expected" errors this ensures we pass a WrappedException,
     * which contains a streamId, to the error handler. This makes
     * sure that whereever possible, the streamId is propagated back
     * to the client.
     * This also releases the capacity acquired for processing as
     * indicated by supplied header.
     */
    private void handleErrorAndRelease(Throwable t, Envelope.Header header)
    {
        release(header);
        handleError(t, header);
    }

    /**
     * For "expected" errors this ensures we pass a WrappedException,
     * which contains a streamId, to the error handler. This makes
     * sure that whereever possible, the streamId is propagated back
     * to the client.
     * This variant doesn't call release as it is intended for use
     * when an error occurs without any capacity being acquired.
     * Typically, this would be the result of an acquisition failure
     * if the THROW_ON_OVERLOAD option has been specified by the client.
     */
    private void handleError(Throwable t, Envelope.Header header)
    {
        handleError(t, header.streamId);
    }

    /**
     * For "expected" errors this ensures we pass a WrappedException,
     * which contains a streamId, to the error handler. This makes
     * sure that whereever possible, the streamId is propagated back
     * to the client.
     * This variant doesn't call release as it is intended for use
     * when an error occurs without any capacity being acquired.
     * Typically, this would be the result of an acquisition failure
     * if the THROW_ON_OVERLOAD option has been specified by the client.
     */
    private void handleError(Throwable t, int streamId)
    {
        errorHandler.accept(ErrorMessage.wrap(t, streamId));
    }

    /**
     * For use in the case where the error can't be mapped to a specific stream id,
     * such as a corrupted frame, or when extracting a CQL message from the frame's
     * payload fails. This does not attempt to release any resources, as these errors
     * should only occur before any capacity acquisition is attempted (e.g. on receipt
     * of a corrupt frame, or failure to extract a CQL message from the envelope).
     */
    private void handleError(Throwable t)
    {
        errorHandler.accept(t);
    }

    // Acts as a Dispatcher.FlushItemConverter
    private Framed toFlushItem(Channel channel, Message.Request request, Message.Response response)
    {
        // Returns a FlushItem.Framed instance which wraps a Consumer<FlushItem> that performs
        // the work of returning the capacity allocated for processing the request.
        // The Dispatcher will call this to obtain the FlushItem to enqueue with its Flusher once
        // a dispatched request has been processed.

        Envelope.Header header = request.getSource().header;
        Envelope responseFrame = response.encode(header.version, header.streamId);
        int responseSize = envelopeSize(responseFrame.header);
        ClientMessageSizeMetrics.bytesSent.inc(responseSize);
        ClientMessageSizeMetrics.bytesSentPerResponse.update(responseSize);

        return new Framed(channel,
                          responseFrame,
                          request.getSource(),
                          payloadAllocator,
                          this);
    }

    @Override
    public void cleanup(Flusher.FlushItem<Envelope> flushItem)
    {
        release(flushItem.requestEnvelope.header);
        flushItem.requestEnvelope.release();
        flushItem.responseEnvelope.release();
    }

    private void release(Envelope.Header header)
    {
        releaseCapacity(Ints.checkedCast(header.bodySizeInBytes));
        channelPayloadBytesInFlight -= header.bodySizeInBytes;
    }

    /*
     * Handling of multi-frame large messages
     */
    protected boolean processFirstFrameOfLargeMessage(IntactFrame frame, Limit endpointReserve, Limit globalReserve) throws IOException
    {
        ShareableBytes bytes = frame.contents;
        ByteBuffer buf = bytes.get();
        try
        {
            Envelope.Decoder.HeaderExtractionResult extracted = envelopeDecoder.extractHeader(buf);
            if (!extracted.isSuccess())
            {
                // Hard fail on any decoding error as we can't trust the subsequent frames of
                // the large message. The stream id is a best-effort value read before extraction
                // failed, so route it back where possible rather than defaulting.
                decoder.discard();
                handleError(ProtocolException.toFatalException(extracted.error()), extracted.streamId());
                return false;
            }

            Envelope.Header header = extracted.header();
            // the frames of a multi-frame envelope hold only that envelope
            if (header.bodySizeInBytes < buf.remaining() - Envelope.Header.LENGTH)
            {
                ProtocolException error = new ProtocolException(String.format("Invalid value for envelope header body length field: %d, " +
                                                                              "its first frame holds %d bytes of the body",
                                                                              header.bodySizeInBytes, buf.remaining() - Envelope.Header.LENGTH));
                decoder.discard();
                handleError(ProtocolException.toFatalException(error), header.streamId);
                return false;
            }

            // max CQL message size defaults to 256mb, so should be safe to downcast
            int messageSize = Ints.checkedCast(header.bodySizeInBytes);
            receivedBytes += buf.remaining();

            if (serverConnection != null && serverConnection.stage() != ConnectionStage.READY)
            {
                // Disallow any multiframe messages before the connection reaches the READY state.
                // This guards against being swamped with oversize messages from unauthenticated
                // clients. In this case, we raise a fatal error and close the connection so it does
                // not make sense to continue processing subsequent frames
                decoder.discard();
                handleError(ProtocolException.toFatalException(new OversizedAuthMessageException(
                            MULTI_FRAME_AUTH_ERROR_MESSAGE_PREFIX +
                            "type = " + header.type + ", size = " + header.bodySizeInBytes)), header.streamId);
                ClientMetrics.instance.markRequestDiscarded();
                return false;
            }
            
            LargeMessage largeMessage = new LargeMessage(header);
            if (messageSize > DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes())
            {
                ClientMetrics.instance.markRequestDiscarded();
                // Mark as too big so that discard the message after consuming any subsequent frames
                largeMessage.markTooBig();
            }
            else if (throwOnOverload)
            {
                if (!acquireCapacity(header, endpointReserve, globalReserve))
                {
                    // In the case of large messages, never stop processing incoming frames
                    // as this will halt the client meaning no further frames will be sent,
                    // leading to starvation.
                    // If the throwOnOverload option is set, don't process the message once
                    // read, return an error response to notify the client that resource
                    // limits have been exceeded. If the option isn't set, the only thing we
                    // can do is to consume the subsequent frames and process the message.
                    // Large and small messages are never interleaved for a single client, so
                    // we know that this client will finish sending the large message before
                    // anything else. Other clients sending small messages concurrently will
                    // be backpressured by the global resource limits. The server is still
                    // vulnerable to overload by multiple clients sending large messages
                    // concurrently.

                    // Mark as overloaded so that discard the message after consuming any subsequent frames.
                    ClientMetrics.instance.markRequestDiscarded();
                    logOverload(endpointReserve, globalReserve, header, messageSize);
                    largeMessage.markOverloaded(Overload.BYTES_IN_FLIGHT);
                }
                else
                {
                    Overload backpressure = Overload.NONE;
                    if (DatabaseDescriptor.getNativeTransportRateLimitingEnabled() && !requestRateLimiter.tryReserve())
                        backpressure = Overload.REQUESTS;
                    else if (!dispatcher.hasQueueCapacity())
                        backpressure = Overload.QUEUE_TIME;

                    if (backpressure != Overload.NONE)
                    {
                        ClientMetrics.instance.markRequestDiscarded();
                        logOverload(endpointReserve, globalReserve, header, messageSize);

                        // Mark as overloaded so that we discard the message after consuming any subsequent frames.
                        // (i.e. Request resources we may already have acquired above will be released.)
                        largeMessage.markOverloaded(backpressure);

                        supplyFirstFrameOfLargeMessage(largeMessage, frame);
                        return true;
                    }
                }
            }
            else // throwOnOverload = false
            {
                if (acquireCapacityAndQueueOnFailure(header, endpointReserve, globalReserve))
                {
                    long delay = -1;
                    Overload backpressure = Overload.NONE;

                    if (DatabaseDescriptor.getNativeTransportRateLimitingEnabled())
                    {
                        delay = requestRateLimiter.reserveAndGetDelay(RATE_LIMITER_DELAY_UNIT);

                        if (delay > 0)
                            backpressure = Overload.REQUESTS;
                    }

                    if (backpressure == Overload.NONE && !dispatcher.hasQueueCapacity())
                    {
                        delay = queueBackpressure.markAndGetDelay(RATE_LIMITER_DELAY_UNIT);

                        if (delay > 0)
                            backpressure = Overload.QUEUE_TIME;
                    }

                    if (delay > 0)
                    {
                        largeMessage.markBackpressure(backpressure);
                        supplyFirstFrameOfLargeMessage(largeMessage, frame);

                        if (decoder.isActive())
                            ClientMetrics.instance.pauseConnection();

                        scheduleConnectionWakeupTask(delay, RATE_LIMITER_DELAY_UNIT);
                        return false;
                    }
                }
                else
                {
                    // we checked previously that messageSize <= native_transport_max_message_size
                    // and native_transport_max_message_size <= native_transport_max_request_data_in_flight
                    // and native_transport_max_message_size <= native_transport_max_request_data_in_flight_per_ip
                    // so, a starvation is not possible for the following case:
                    // a connection is blocked forever if somebody tries to send a single too big message > total rate limiting capacity.
                    // Once other messages in the same or other CQL connections are processed and capacity is returned to the limits
                    // we have enough capacity to acquire it for the current large message.
                    if (decoder.isActive())
                        ClientMetrics.instance.pauseConnection();
                    return false;
                }
            }

            supplyFirstFrameOfLargeMessage(largeMessage, frame);
            return true;
        }
        catch (Exception e)
        {
            throw new IOException("Error decoding CQL Message", e);
        }
    }

    private static OversizedCQLMessageException buildOversizedCQLMessageException(long messageBodySize)
    {
        return new OversizedCQLMessageException("CQL Message of size " + messageBodySize
                                                + " bytes exceeds allowed maximum of "
                                                + DatabaseDescriptor.getNativeTransportMaxMessageSizeInBytes() + " bytes");
    }

    @Override
    protected void processFrameBeyondLargeMessage(FrameDecoder.Frame frame)
    {
        LargeMessage largeMessage = (LargeMessage) this.largeMessage;
        ProtocolException error = new ProtocolException(String.format("Invalid frame of a multi-frame envelope: %d bytes, " +
                                                                      "%d bytes of the envelope are left",
                                                                      frame.frameSize, largeMessage.remaining()));
        decoder.discard();
        handleError(ProtocolException.toFatalException(error), largeMessage.streamId());
    }

    protected String id()
    {
        return channel.id().asShortText();
    }

    private void scheduleConnectionWakeupTask(long waitLength, TimeUnit unit)
    {
        channel.eventLoop().schedule(() ->
                                     {
                                         try
                                         {
                                             // We might have already reactivated via another wake task.
                                             if (!decoder.isActive())
                                             {
                                                 decoder.reactivate();

                                                 // Only update the relevant metric if we've actually activated.
                                                 if (decoder.isActive())
                                                     ClientMetrics.instance.unpauseConnection();
                                             }
                                         }
                                         catch (Throwable t)
                                         {
                                             fatalExceptionCaught(t);
                                         }
                                     },
                                     waitLength,
                                     unit);
    }

    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    private boolean acquireCapacityAndQueueOnFailure(Envelope.Header header, Limit endpointReserve, Limit globalReserve)
    {
        int bytesRequired = Ints.checkedCast(header.bodySizeInBytes);
        long currentTimeNanos = approxTime.now();
        return acquireCapacity(endpointReserve, globalReserve, bytesRequired, currentTimeNanos, Long.MAX_VALUE);
    }

    @SuppressWarnings("BooleanMethodIsAlwaysInverted")
    private boolean acquireCapacity(Envelope.Header header, Limit endpointReserve, Limit globalReserve)
    {
        int bytesRequired = Ints.checkedCast(header.bodySizeInBytes);
        return acquireCapacity(endpointReserve, globalReserve, bytesRequired) == ResourceLimits.Outcome.SUCCESS;
    }

    /*
     * Although it would be possible to recover when certain types of corrupt frame are encountered,
     * this could cause problems for clients as the payload may contain CQL messages from multiple
     * streams. Simply dropping the corrupt frame or returning an error response would not give the
     * client enough information to map back to inflight requests, leading to timeouts.
     * Instead, we need to fail fast, possibly dropping the connection whenever a corrupt frame is
     * encountered. Consequently, we terminate the connection (via a ProtocolException) whenever a
     * corrupt frame is encountered, regardless of its type.
     */
    protected void processCorruptFrame(FrameDecoder.CorruptFrame frame)
    {
        corruptFramesUnrecovered++;
        String error = String.format("%s invalid, unrecoverable CRC mismatch detected in frame %s. Read %d, Computed %d",
                                     id(), frame.isRecoverable() ? "body" : "header", frame.readCRC, frame.computedCRC);

        noSpamLogger.error(error);

        // If this is part of a multi-frame message, process it before passing control to the error handler.
        // This is so we can take care of any housekeeping associated with large messages.
        if (!frame.isSelfContained)
        {
            if (null == largeMessage) // first frame of a large message
                receivedBytes += frame.frameSize;
            else if (!processSubsequentFrameOfLargeMessage(frame)) // subsequent frame of a large message
                return; // the frame ran past the end of the message, which failed the connection
        }

        decoder.discard();
        handleError(ProtocolException.toFatalException(new ProtocolException(error)));
    }

    protected void fatalExceptionCaught(Throwable cause)
    {
        decoder.discard();
        logger.warn("Unrecoverable exception caught in CQL message processing pipeline, closing the connection", cause);
        channel.close();
    }

    static int envelopeSize(Envelope.Header header)
    {
        return Envelope.Header.LENGTH + Ints.checkedCast(header.bodySizeInBytes);
    }

    private class LargeMessage extends AbstractMessageHandler.LargeMessage<Envelope.Header>
    {
        private static final long EXPIRES_AT = Long.MAX_VALUE;

        private Overload overload = Overload.NONE;
        private Overload backpressure = Overload.NONE;
        private boolean tooBig = false;

        private LargeMessage(Envelope.Header header)
        {
            super(envelopeSize(header), header, EXPIRES_AT, false);
        }

        private int remaining()
        {
            return size - received;
        }

        private int streamId()
        {
            return header.streamId;
        }

        private Envelope assembleFrame()
        {
            ByteBuf body = Unpooled.wrappedBuffer(buffers.stream()
                                                          .map(ShareableBytes::get)
                                                          .toArray(ByteBuffer[]::new));

            body.readerIndex(Envelope.Header.LENGTH);
            body.retain();
            return new Envelope(header, body);
        }

        /**
         * Used to indicate that a message should be dropped and not processed.
         * We do this on receipt of the first frame of a large message if sufficient capacity
         * cannot be acquired to process it and throwOnOverload is set for the connection.
         * In this case, the client has elected to shed load rather than apply backpressure
         * so we must ensure that subsequent frames are consumed from the channel. At that
         * point an error response is returned to the client, rather than processing the message.
         */
        private void markOverloaded(Overload overload)
        {
            this.overload = overload;
        }

        private void markBackpressure(Overload backpressure)
        {
            this.backpressure = backpressure;
        }

        private void markTooBig()
        {
            this.tooBig = true;
        }

        @Override
        protected void onIntactFrame(IntactFrame frame)
        {
            if (tooBig || overload != Overload.NONE)
                // we do not want to add the frame to buffers (to not consume a lot of memory and throw it away later
                frame.consume();
            else
                super.onIntactFrame(frame);
        }

        @Override
        protected void onComplete()
        {
            // the corrupt frame released the capacity, and the fatal error sent for it answers the request
            if (isCorrupt)
                return;

            if (tooBig)
                // we haven't accuired a capacity for too big messages to release it
                handleError(buildOversizedCQLMessageException(header.bodySizeInBytes), header);
            else if (overload != Overload.NONE)
                if (overload == Overload.BYTES_IN_FLIGHT)
                    // we haven't accuired a capacity successfully to release it
                    handleError(buildOverloadedException(endpointReserveCapacity, globalReserveCapacity, requestRateLimiter, overload), header);
                else
                    handleErrorAndRelease(buildOverloadedException(endpointReserveCapacity, globalReserveCapacity, requestRateLimiter, overload), header);
            else
            {
                Envelope request = assembleFrame();
                // processRequest releases the capacity, also on a fatal error, which discards the decoder and can run
                // its close, and the handler's abort, from within processRequest
                CQLMessageHandler.this.largeMessage = null;
                try
                {
                    processRequest(request, backpressure);
                }
                finally
                {
                    // the request is decoded by now, and its body is a view of the buffers
                    releaseBuffers();
                }
            }
        }

        @Override
        protected void abort()
        {
            if (!isExpired && !isCorrupt)
                releaseBuffersAndCapacity();
        }

        /**
         * Only the body size is acquired, and nothing for a message that is too big or overloaded on bytes in flight.
         */
        @Override
        protected void releaseBuffersAndCapacity()
        {
            releaseBuffers();
            if (!tooBig && overload != Overload.BYTES_IN_FLIGHT)
                releaseCapacity(Ints.checkedCast(header.bodySizeInBytes));
        }
    }

    static class OversizedAuthMessageException extends ProtocolException
    {
        OversizedAuthMessageException(String message)
        {
            super(message);
        }
    }
}
