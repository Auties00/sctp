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

import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;

import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleFullySent;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.EventAssertions.isLifecycleDelivered;
import static com.github.auties00.sctp.support.EventAssertions.isLifecycleEnd;
import static com.github.auties00.sctp.support.EventAssertions.isLifecycleExpired;
import static com.github.auties00.sctp.support.EventAssertions.isLifecycleMaybeExpired;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for message lifecycle: lifetime-limited (RFC 3758) messages that expire before
 * or during transfer, and the lifecycle events (delivered / expired / maybe-expired / end) emitted
 * for tracked messages. Ported from {@code socket/socket_tests.rs}.
 */
class MessageLifecycleTest {
    @Test
    void sendsMessagesWithLowLifetime() throws SendException {
        var now = SocketTime.zero();
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());
        connectSockets(socketA, socketZ);

        // Queue a few small messages with low lifetime, both ordered and unordered, and validate
        // that all are delivered.
        final var iterations = 100;
        for (var i = 0; i < iterations; i++) {
            var s = SendOptions.builder()
                    .unordered((i % 2) == 0)
                    .lifetime(Duration.ofMillis(i % 3))
                    .build();
            socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])), s);
        }

        while (true) {
            // Mock that the time always goes forward.
            now = now.plus(Duration.ofMillis(1));
            socketA.advanceTime(now);
            socketZ.advanceTime(now);

            var again = false;
            var eventA = socketA.pollEvent();
            if (eventA.isPresent()) {
                if (eventA.get() instanceof SocketEvent.SendPacket(var send)) {
                    socketZ.handleInput(send);
                }
                again = true;
            }
            var eventZ = socketZ.pollEvent();
            if (eventZ.isPresent()) {
                if (eventZ.get() instanceof SocketEvent.SendPacket(var send)) {
                    socketA.handleInput(send);
                }
                again = true;
            }
            if (!again) {
                break;
            }
        }
        assertEquals(iterations, socketZ.messagesReadyCount());
    }

    @Test
    void discardsMessagesWithLowLifetimeIfMustBuffer() throws SendException {
        var options = defaultOptions();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // Fill up the send buffer with a large message.
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[20 * options.mtu()])),
                SendOptions.defaults());

        var lifetime0 = SendOptions.builder()
                .unordered(true)
                .lifetime(Duration.ZERO)
                .build();
        var lifetime1 = SendOptions.builder()
                .unordered(true)
                .lifetime(Duration.ofMillis(1))
                .build();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[3])), lifetime0);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[3])), lifetime1);
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[2])), lifetime0);

        while (true) {
            // Mock that the time always goes forward.
            now = now.plus(Duration.ofMillis(1));
            socketA.advanceTime(now);
            socketZ.advanceTime(now);

            var again = false;
            var eventA = socketA.pollEvent();
            if (eventA.isPresent()) {
                if (eventA.get() instanceof SocketEvent.SendPacket(var send)) {
                    socketZ.handleInput(send);
                }
                again = true;
            }
            var eventZ = socketZ.pollEvent();
            if (eventZ.isPresent()) {
                if (eventZ.get() instanceof SocketEvent.SendPacket(var send)) {
                    socketA.handleInput(send);
                }
                again = true;
            }
            if (!again) {
                break;
            }
        }

        // The large message should be delivered. It was sent reliably.
        assertEquals(20 * options.mtu(), socketZ.nextMessage().orElseThrow().payload().remaining());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void lifecycleEventsAreGeneratedForAckedMessages() throws SendException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(101), ByteBuffer.wrap(new byte[options.mtu()])),
                SendOptions.builder().lifecycleId(new LifecycleId(41)).build());
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(102), ByteBuffer.wrap(new byte[options.mtu()])),
                SendOptions.defaults());
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(103), ByteBuffer.wrap(new byte[options.mtu()])),
                SendOptions.builder().lifecycleId(new LifecycleId(42)).build());

        var result = exchangePackets(socketA, socketZ);
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleDelivered(new LifecycleId(41))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleDelivered(new LifecycleId(42))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleEnd(new LifecycleId(41))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleEnd(new LifecycleId(42))));
    }

    @Test
    void lifecycleEventsForFailMaxRetransmissions() throws SendException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(101), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                SendOptions.builder()
                        .maxRetransmissions(0)
                        .lifecycleId(new LifecycleId(41))
                        .build());
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(102), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                SendOptions.builder()
                        .maxRetransmissions(0)
                        .lifecycleId(new LifecycleId(42))
                        .build());
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(103), ByteBuffer.wrap(new byte[options.mtu() - 100])),
                SendOptions.builder()
                        .maxRetransmissions(0)
                        .lifecycleId(new LifecycleId(43))
                        .build());

        // A -> DATA -> Z
        expectLifecycleFullySent(socketA.pollEvent());
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA -> /lost/ Z
        expectLifecycleFullySent(socketA.pollEvent());
        expectSentPacket(socketA.pollEvent());

        var result = exchangePackets(socketA, socketZ);
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleDelivered(new LifecycleId(41))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleMaybeExpired(new LifecycleId(42))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleDelivered(new LifecycleId(43))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleEnd(new LifecycleId(41))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleEnd(new LifecycleId(42))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleEnd(new LifecycleId(43))));
    }

    @Test
    void lifecycleEventsForExpiredMessageWithRetransmitLimit() throws SendException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(101), ByteBuffer.wrap(new byte[20 * options.mtu()])),
                SendOptions.builder()
                        .maxRetransmissions(0)
                        .lifecycleId(new LifecycleId(41))
                        .build());

        // A -> DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A -> DATA -> /lost/ Z
        expectSentPacket(socketA.pollEvent());

        var result = exchangePackets(socketA, socketZ);
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleExpired(new LifecycleId(41))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleEnd(new LifecycleId(41))));
    }

    @Test
    void lifecycleEventsForExpiredMessageWithLifetimeLimit() throws SendException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        // Send it before the socket is connected, to prevent it from being sent too quickly. The
        // idea is that it should be expired before even attempting to send it in full.
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(101), ByteBuffer.wrap(new byte[20 * options.mtu()])),
                SendOptions.builder()
                        .lifetime(Duration.ofMillis(100))
                        .lifecycleId(new LifecycleId(41))
                        .build());
        socketA.advanceTime(SocketTime.zero().plus(Duration.ofMillis(200)));
        socketA.connect();

        var result = exchangePackets(socketA, socketZ);
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleExpired(new LifecycleId(41))));
        assertTrue(result.eventsA().stream().anyMatch(isLifecycleEnd(new LifecycleId(41))));
    }
}
