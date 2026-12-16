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

import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

import com.google.common.base.Strings;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.WriteType;
import org.apache.cassandra.exceptions.CasWriteTimeoutException;
import org.apache.cassandra.exceptions.CasWriteUnknownResultException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.accord.exceptions.AccordWriteExhaustedException;
import org.apache.cassandra.service.accord.exceptions.AccordWritePreemptedException;
import org.apache.cassandra.transport.messages.EncodeAndDecodeTestBase;
import org.apache.cassandra.transport.messages.ErrorMessage;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ErrorMessageTest extends EncodeAndDecodeTestBase<ErrorMessage>
{
    private static Map<InetAddressAndPort, RequestFailureReason> failureReasonMap1;
    private static Map<InetAddressAndPort, RequestFailureReason> failureReasonMap2;

    @BeforeClass
    public static void setUpFixtures() throws UnknownHostException
    {
        failureReasonMap1 = new HashMap<>();
        failureReasonMap1.put(InetAddressAndPort.getByName("127.0.0.1"), RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        failureReasonMap1.put(InetAddressAndPort.getByName("127.0.0.2"), RequestFailureReason.READ_TOO_MANY_TOMBSTONES);
        failureReasonMap1.put(InetAddressAndPort.getByName("127.0.0.3"), RequestFailureReason.UNKNOWN);

        failureReasonMap2 = new HashMap<>();
        failureReasonMap2.put(InetAddressAndPort.getByName("127.0.0.1"), RequestFailureReason.UNKNOWN);
        failureReasonMap2.put(InetAddressAndPort.getByName("127.0.0.2"), RequestFailureReason.UNKNOWN);
    }

    @Test
    public void testV5ReadFailureSerDeser()
    {
        int receivedBlockFor = 3;
        ConsistencyLevel consistencyLevel = ConsistencyLevel.ALL;
        boolean dataPresent = false;
        ReadFailureException rfe = new ReadFailureException(consistencyLevel, receivedBlockFor, receivedBlockFor, dataPresent, failureReasonMap1);

        ErrorMessage deserialized = encodeThenDecode(ErrorMessage.fromTransportException(rfe), ProtocolVersion.V5);
        ReadFailureException deserializedRfe = (ReadFailureException) deserialized.error;

        assertEquals(failureReasonMap1, deserializedRfe.failureReasonByEndpoint);
        assertEquals(receivedBlockFor, deserializedRfe.received);
        assertEquals(receivedBlockFor, deserializedRfe.blockFor);
        assertEquals(consistencyLevel, deserializedRfe.consistency);
        assertEquals(dataPresent, deserializedRfe.dataPresent);
    }

    @Test
    public void testV5WriteFailureSerDeser()
    {
        int receivedBlockFor = 3;
        ConsistencyLevel consistencyLevel = ConsistencyLevel.ALL;
        WriteType writeType = WriteType.SIMPLE;
        WriteFailureException wfe = new WriteFailureException(consistencyLevel, receivedBlockFor, receivedBlockFor, writeType, failureReasonMap2);

        ErrorMessage deserialized = encodeThenDecode(ErrorMessage.fromTransportException(wfe), ProtocolVersion.V5);
        WriteFailureException deserializedWfe = (WriteFailureException) deserialized.error;

        assertEquals(failureReasonMap2, deserializedWfe.failureReasonByEndpoint);
        assertEquals(receivedBlockFor, deserializedWfe.received);
        assertEquals(receivedBlockFor, deserializedWfe.blockFor);
        assertEquals(consistencyLevel, deserializedWfe.consistency);
        assertEquals(writeType, deserializedWfe.writeType);
    }

    @Test
    public void testV5CasWriteTimeoutSerDeser()
    {
        int contentions = 1;
        int receivedBlockFor = 3;
        ConsistencyLevel consistencyLevel = ConsistencyLevel.SERIAL;
        CasWriteTimeoutException ex = new CasWriteTimeoutException(WriteType.CAS, consistencyLevel, 0, receivedBlockFor, contentions);

        ErrorMessage deserialized = encodeThenDecode(ErrorMessage.fromTransportException(ex), ProtocolVersion.V5);
        assertTrue(deserialized.error instanceof CasWriteTimeoutException);
        CasWriteTimeoutException deserializedEx = (CasWriteTimeoutException) deserialized.error;

        assertEquals(WriteType.CAS, deserializedEx.writeType);
        assertEquals(contentions, deserializedEx.contentions);
        assertEquals(consistencyLevel, deserializedEx.consistency);
        assertEquals(0, deserializedEx.received);
        assertEquals(receivedBlockFor, deserializedEx.blockFor);
        assertEquals(ex.getMessage(), deserializedEx.getMessage());
        assertTrue(deserializedEx.getMessage().contains("CAS operation timed out: received 0 of 3 required responses after 1 contention retries"));
    }

    @Test
    public void testV4CasWriteTimeoutSerDeser()
    {
        int contentions = 1;
        int receivedBlockFor = 3;
        ConsistencyLevel consistencyLevel = ConsistencyLevel.SERIAL;
        CasWriteTimeoutException ex = new CasWriteTimeoutException(WriteType.CAS, consistencyLevel, receivedBlockFor, receivedBlockFor, contentions);

        ErrorMessage deserialized = encodeThenDecode(ErrorMessage.fromTransportException(ex), ProtocolVersion.V4);
        assertTrue(deserialized.error instanceof WriteTimeoutException);
        assertFalse(deserialized.error instanceof CasWriteTimeoutException);
        WriteTimeoutException deserializedEx = (WriteTimeoutException) deserialized.error;

        assertEquals(WriteType.CAS, deserializedEx.writeType);
        assertEquals(consistencyLevel, deserializedEx.consistency);
        assertEquals(receivedBlockFor, deserializedEx.received);
        assertEquals(receivedBlockFor, deserializedEx.blockFor);
    }

    @Test
    public void testV5CasWriteTimeoutEncodedSize()
    {
        CasWriteTimeoutException ex = new CasWriteTimeoutException(WriteType.CAS, ConsistencyLevel.SERIAL, 0, 3, 7);

        ErrorMessage deserialized = encodeThenDecodeFully(ErrorMessage.fromTransportException(ex), ProtocolVersion.V5);
        assertTrue(deserialized.error instanceof CasWriteTimeoutException);
        assertEquals(7, ((CasWriteTimeoutException) deserialized.error).contentions);
    }

    @Test
    public void testV5PlainCasWriteTimeoutSerDeser()
    {
        assertV5CasWriteTimeoutWithoutContentions(new WriteTimeoutException(WriteType.CAS, ConsistencyLevel.SERIAL, 0, 3, "txn timed out"));
    }

    @Test
    public void testV5AccordWritePreemptedSerDeser()
    {
        assertV5CasWriteTimeoutWithoutContentions(new AccordWritePreemptedException(0, 3, "txn preempted"));
    }

    @Test
    public void testV5AccordWriteExhaustedSerDeser()
    {
        assertV5CasWriteTimeoutWithoutContentions(new AccordWriteExhaustedException(0, 3, "txn exhausted"));
    }

    @Test
    public void testV5CasWriteTimeoutWithSimpleWriteTypeSerDeser()
    {
        // legacy Paxos wraps SIMPLE commit timeouts in CasWriteTimeoutException
        CasWriteTimeoutException ex = new CasWriteTimeoutException(WriteType.SIMPLE, ConsistencyLevel.QUORUM, 1, 2, 3);

        ErrorMessage deserialized = encodeThenDecodeFully(ErrorMessage.fromTransportException(ex), ProtocolVersion.V5);
        assertFalse(deserialized.error instanceof CasWriteTimeoutException);
        assertEquals(WriteType.SIMPLE, ((WriteTimeoutException) deserialized.error).writeType);
    }

    @Test
    public void testV4PlainCasWriteTimeoutSerDeser()
    {
        WriteTimeoutException ex = new WriteTimeoutException(WriteType.CAS, ConsistencyLevel.SERIAL, 0, 3, "txn timed out");
        ErrorMessage message = ErrorMessage.fromTransportException(ex);

        ByteBuf buffer = Unpooled.buffer();
        getCodec().encode(message, buffer, ProtocolVersion.V4);
        // v4: no contentions after the write type
        assertEquals("CAS", buffer.toString(buffer.writerIndex() - 3, 3, StandardCharsets.US_ASCII));

        ErrorMessage deserialized = encodeThenDecodeFully(message, ProtocolVersion.V4);
        assertFalse(deserialized.error instanceof CasWriteTimeoutException);
        assertEquals(WriteType.CAS, ((WriteTimeoutException) deserialized.error).writeType);
    }

    private void assertV5CasWriteTimeoutWithoutContentions(WriteTimeoutException ex)
    {
        ErrorMessage deserialized = encodeThenDecodeFully(ErrorMessage.fromTransportException(ex), ProtocolVersion.V5);
        assertTrue(deserialized.error instanceof CasWriteTimeoutException);
        CasWriteTimeoutException deserializedEx = (CasWriteTimeoutException) deserialized.error;

        assertEquals(WriteType.CAS, deserializedEx.writeType);
        assertEquals(0, deserializedEx.contentions);
        assertEquals(ex.consistency, deserializedEx.consistency);
        assertEquals(ex.received, deserializedEx.received);
        assertEquals(ex.blockFor, deserializedEx.blockFor);
    }

    /**
     * Unlike encodeThenDecode, checks that encodedSize matches the bytes written and that decode reads all of them.
     */
    private ErrorMessage encodeThenDecodeFully(ErrorMessage message, ProtocolVersion version)
    {
        ByteBuf buffer = Unpooled.buffer();
        getCodec().encode(message, buffer, version);
        assertEquals(getCodec().encodedSize(message, version), buffer.readableBytes());
        ErrorMessage deserialized = getCodec().decode(buffer, version);
        assertEquals(0, buffer.readableBytes());
        return deserialized;
    }

    @Test
    public void testV5CasWriteResultUnknownSerDeser()
    {
        int receivedBlockFor = 3;
        ConsistencyLevel consistencyLevel = ConsistencyLevel.SERIAL;
        CasWriteUnknownResultException ex = new CasWriteUnknownResultException(consistencyLevel, receivedBlockFor, receivedBlockFor);

        ErrorMessage deserialized = encodeThenDecode(ErrorMessage.fromTransportException(ex), ProtocolVersion.V5);
        assertTrue(deserialized.error instanceof CasWriteUnknownResultException);
        CasWriteUnknownResultException deserializedEx = (CasWriteUnknownResultException) deserialized.error;

        assertEquals(consistencyLevel, deserializedEx.consistency);
        assertEquals(receivedBlockFor, deserializedEx.received);
        assertEquals(receivedBlockFor, deserializedEx.blockFor);
        assertEquals(ex.getMessage(), deserializedEx.getMessage());
        assertTrue(deserializedEx.getMessage().contains("CAS operation result is unknown"));
    }

    @Test
    public void testV4CasWriteResultUnknownSerDeser()
    {
        int receivedBlockFor = 3;
        ConsistencyLevel consistencyLevel = ConsistencyLevel.SERIAL;
        CasWriteUnknownResultException ex = new CasWriteUnknownResultException(consistencyLevel, receivedBlockFor, receivedBlockFor);

        ErrorMessage deserialized = encodeThenDecode(ErrorMessage.fromTransportException(ex), ProtocolVersion.V4);
        assertTrue(deserialized.error instanceof WriteTimeoutException);
        assertFalse(deserialized.error instanceof CasWriteUnknownResultException);
        WriteTimeoutException deserializedEx = (WriteTimeoutException) deserialized.error;

        assertEquals(consistencyLevel, deserializedEx.consistency);
        assertEquals(receivedBlockFor, deserializedEx.received);
        assertEquals(receivedBlockFor, deserializedEx.blockFor);
    }

    @Test
    public void testMessageOverMaxStringLength()
    {
        // one 1-byte character, then 4-byte characters (surrogate pairs)
        String message = "a" + Strings.repeat("\uD83D\uDE00", 10000);
        ErrorMessage error = ErrorMessage.fromTransportException(new SyntaxException(message));

        assertEquals(4 + 2 + 1 + 4 * 8191, getCodec().encodedSize(error, ProtocolVersion.V5));
        ErrorMessage deserialized = encodeThenDecode(error, ProtocolVersion.V5);
        assertEquals(message.substring(0, 1 + 2 * 8191), deserialized.error.getMessage());
    }

    /**
     * Make sure that the map passed in to create a Read/WriteFailureException is copied
     * so later modifications to the map passed in don't affect the map in the exception.
     *
     * This is to prevent potential issues in serialization if the map created in
     * ReadCallback/AbstractWriteResponseHandler is modified due to a delayed failure
     * response after the exception is created.
     */
    @Test
    public void testRequestFailureExceptionMakesCopy() throws UnknownHostException
    {
        Map<InetAddressAndPort, RequestFailureReason> modifiableFailureReasons = new HashMap<>(failureReasonMap1);
        ReadFailureException rfe = new ReadFailureException(ConsistencyLevel.ALL, 3, 3, false, modifiableFailureReasons);
        WriteFailureException wfe = new WriteFailureException(ConsistencyLevel.ALL, 3, 3, WriteType.SIMPLE, modifiableFailureReasons);

        modifiableFailureReasons.put(InetAddressAndPort.getByName("127.0.0.4"), RequestFailureReason.UNKNOWN);

        assertEquals(failureReasonMap1, rfe.failureReasonByEndpoint);
        assertEquals(failureReasonMap1, wfe.failureReasonByEndpoint);
    }

    protected Message.Codec<ErrorMessage> getCodec()
    {
        return ErrorMessage.codec;
    }
}
