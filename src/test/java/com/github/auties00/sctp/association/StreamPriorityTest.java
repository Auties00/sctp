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

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for stream priorities: defaults, runtime changes, and priority-ordered
 * delivery of small and large (interleaved) messages, including preemption of lower-priority
 * messages. Ported from {@code socket/socket_tests.rs}.
 */
class StreamPriorityTest {
    @Test
    void streamHasInitialPriority() {
        var options = SctpOptions.builder().defaultStreamPriority(42).build();
        var socketA = createSocket("A", options);

        assertEquals(42, socketA.streamPriority(new StreamId(1)));
        assertEquals(42, socketA.streamPriority(new StreamId(2)));
    }

    @Test
    void sendZeroPriorityMessage() throws SendException {
        var options = defaultOptions().toBuilder().enableMessageInterleaving(true).build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.setStreamPriority(new StreamId(1), 0);
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2, 3})),
                SendOptions.defaults());

        exchangePackets(socketA, socketZ);
        var msg = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), msg.streamId());
        assertArrayEquals(new byte[]{1, 2, 3}, toArray(msg.payload()));
    }

    @Test
    void canChangeStreamPriority() {
        var socketA = createSocket("A", defaultOptions());

        socketA.setStreamPriority(new StreamId(1), 42);
        assertEquals(42, socketA.streamPriority(new StreamId(1)));

        socketA.setStreamPriority(new StreamId(2), 43);
        assertEquals(43, socketA.streamPriority(new StreamId(2)));

        assertEquals(42, socketA.streamPriority(new StreamId(1)));
    }

    @Test
    void smallSentMessagesWithPrioWillArriveInSpecificOrder() throws SendException {
        var options = defaultOptions().toBuilder().enableMessageInterleaving(true).build();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.setStreamPriority(new StreamId(1), 700);
        socketA.setStreamPriority(new StreamId(2), 200);
        socketA.setStreamPriority(new StreamId(3), 100);

        // Enqueue messages before connecting the socket, to ensure they aren't sent as soon as
        // `send` is called.
        var s = SendOptions.defaults();
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(301), ByteBuffer.wrap(new byte[10])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(101), ByteBuffer.wrap(new byte[10])), s);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(201), ByteBuffer.wrap(new byte[10])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(102), ByteBuffer.wrap(new byte[10])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(103), ByteBuffer.wrap(new byte[10])), s);

        socketA.connect();
        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(101), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(102), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(103), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(201), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(301), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void largeSentMessagesWithPrioWillArriveInSpecificOrder() throws SendException {
        var options = defaultOptions().toBuilder().enableMessageInterleaving(true).build();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.setStreamPriority(new StreamId(1), 700);
        socketA.setStreamPriority(new StreamId(2), 200);
        socketA.setStreamPriority(new StreamId(3), 100);

        // Enqueue messages before connecting the socket, to ensure they aren't sent as soon as
        // `send` is called.
        var s = SendOptions.defaults();
        socketA.send(new Message(new StreamId(3), new PayloadProtocolId(301), ByteBuffer.wrap(new byte[options.mtu() * 2])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(101), ByteBuffer.wrap(new byte[options.mtu() * 2])), s);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(201), ByteBuffer.wrap(new byte[options.mtu() * 2])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(102), ByteBuffer.wrap(new byte[options.mtu() * 2])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(103), ByteBuffer.wrap(new byte[options.mtu() * 2])), s);

        socketA.connect();
        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(101), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(102), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(103), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(201), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(301), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void messageWithHigherPrioWillInterruptLowerPrioMessage() throws SendException {
        var options = defaultOptions().toBuilder().enableMessageInterleaving(true).build();
        var s = SendOptions.defaults();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.setStreamPriority(new StreamId(2), 128);
        socketA.send(new Message(new StreamId(2), new PayloadProtocolId(201), ByteBuffer.wrap(new byte[20 * options.mtu()])), s);

        // Due to a non-zero initial congestion window, the message will already start to send, but
        // will not succeed to be sent completely before filling the congestion window or stopping
        // due to reaching how many packets that can be sent at once (max burst). The important
        // thing is that the entire message doesn't get sent in full.

        // Now enqueue two messages; one small and one large higher priority message.

        socketA.setStreamPriority(new StreamId(1), 512);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(101), ByteBuffer.wrap(new byte[10])), s);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(102), ByteBuffer.wrap(new byte[20 * options.mtu()])), s);

        exchangePackets(socketA, socketZ);

        assertEquals(new PayloadProtocolId(101), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(102), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertEquals(new PayloadProtocolId(201), socketZ.nextMessage().orElseThrow().payloadProtocol());
        assertTrue(socketZ.nextMessage().isEmpty());
    }
}
