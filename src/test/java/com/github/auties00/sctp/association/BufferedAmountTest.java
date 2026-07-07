// Copyright 2025 The dcSCTP Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.EventAssertions.expectBufferedAmountLow;
import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnError;
import static com.github.auties00.sctp.support.EventAssertions.expectTotalBufferedAmountLow;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for buffered-amount accounting: per-stream and total buffered amounts, and
 * low-watermark event triggering when crossing configured thresholds. Ported from
 * {@code socket/socket_tests.rs}.
 */
class BufferedAmountTest {
    @Test
    void hasReasonableBufferedAmountValues() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        assertEquals(0, socketA.bufferedAmount(new StreamId(1)));

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])), SendOptions.defaults());

        // Sending a small message will directly send it as a single packet, so nothing is left in
        // the queue.
        assertEquals(0, socketA.bufferedAmount(new StreamId(1)));

        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[20 * options.mtu()])),
                SendOptions.defaults());

        // Sending a message will directly start sending a few packets, so the buffered amount is
        // not the full message size.
        assertTrue(socketA.bufferedAmount(new StreamId(1)) > 0);
        assertTrue(socketA.bufferedAmount(new StreamId(1)) < 20 * options.mtu());
    }

    @Test
    void hasDefaultOnBufferedAmountLowValueZero() {
        var socketA = createSocket("A", SctpOptions.defaults());
        assertEquals(0, socketA.bufferedAmountLowThreshold(new StreamId(1)));
    }

    @Test
    void triggersOnBufferedAmountLowWithDefaultValueZero() throws Exception {
        var options = defaultOptions().toBuilder()
                .defaultStreamBufferedAmountLowThreshold(0)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[100])), SendOptions.defaults());
        var events = exchangePackets(socketA, socketZ);

        assertEquals(new StreamId(1), expectBufferedAmountLow(events.pollEventA()));
        assertTrue(socketZ.nextMessage().isPresent());
    }

    @Test
    void doesntTriggerOnBufferedAmountLowIfBelowThreshold() throws Exception {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        socketA.setBufferedAmountLowThreshold(new StreamId(1), 1001);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])), SendOptions.defaults());
        var events = exchangePackets(socketA, socketZ);

        expectNoEvent(events.pollEventA());
        expectNoEvent(events.pollEventZ());
        assertTrue(socketZ.nextMessage().isPresent());
        assertTrue(socketZ.nextMessage().isEmpty());

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])), SendOptions.defaults());
        events = exchangePackets(socketA, socketZ);
        expectNoEvent(events.pollEventA());
        expectNoEvent(events.pollEventZ());
        assertTrue(socketZ.nextMessage().isPresent());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void triggersOnBufferedAmountMultipleTimes() throws Exception {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        socketA.setBufferedAmountLowThreshold(new StreamId(1), 500);
        socketA.setBufferedAmountLowThreshold(new StreamId(2), 500);

        var s = SendOptions.defaults();

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])), s);
        var events = exchangePackets(socketA, socketZ);
        assertEquals(new StreamId(1), expectBufferedAmountLow(events.pollEventA()));
        assertTrue(socketZ.nextMessage().isPresent());
        assertTrue(socketZ.nextMessage().isEmpty());

        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])), s);
        events = exchangePackets(socketA, socketZ);
        assertEquals(new StreamId(2), expectBufferedAmountLow(events.pollEventA()));
        assertTrue(socketZ.nextMessage().isPresent());
        assertTrue(socketZ.nextMessage().isEmpty());

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])), s);
        events = exchangePackets(socketA, socketZ);
        assertEquals(new StreamId(1), expectBufferedAmountLow(events.pollEventA()));
        assertTrue(socketZ.nextMessage().isPresent());
        assertTrue(socketZ.nextMessage().isEmpty());

        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])), s);
        events = exchangePackets(socketA, socketZ);
        assertEquals(new StreamId(2), expectBufferedAmountLow(events.pollEventA()));
        assertTrue(socketZ.nextMessage().isPresent());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void triggersOnBufferedAmountLowOnlyWhenCrossingThreshold() throws Exception {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);

        socketA.setBufferedAmountLowThreshold(new StreamId(1), 1500);

        // Add a few messages to fill up the congestion window. When that is full, messages will
        // start to be fully buffered.
        while (socketA.bufferedAmount(new StreamId(1)) <= 1500) {
            var s = SendOptions.defaults();
            socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[1000])), s);
        }

        var events = exchangePackets(socketA, socketZ);
        assertEquals(new StreamId(1), expectBufferedAmountLow(events.pollEventA()));
        expectNoEvent(events.pollEventA());
    }

    @Test
    void doesntTriggerOnTotalBufferAmountLowWhenBelow() throws Exception {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);

        var s = SendOptions.defaults();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[20000])), s);

        var events = exchangePackets(socketA, socketZ);
        expectNoEvent(events.pollEventA());
    }

    @Test
    void triggersOnTotalBufferAmountLowWhenCrossingThreshold() throws Exception {
        var options = defaultOptions().toBuilder()
                .maxSendBufferSize(200_000)
                .totalBufferedAmountLowThreshold(180_000)
                .defaultStreamBufferedAmountLowThreshold(Integer.MAX_VALUE) // usize::MAX
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Fill up the send queue completely.
        while (true) {
            try {
                socketA.send(
                        new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[20 * 1000])),
                        SendOptions.defaults());
            } catch (SendException.ResourceExhaustion exception) {
                break;
            }
        }

        var events = exchangePackets(socketA, socketZ);
        assertEquals(ErrorKind.RESOURCE_EXHAUSTION, expectOnError(events.pollEventA()));
        expectTotalBufferedAmountLow(events.pollEventA());
        expectNoEvent(events.pollEventA());
    }
}
