// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp;

import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.exception.SuspendException;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.DatagramChannel;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Integration tests for the public non-blocking {@link SctpChannel}: two channels talk to each
 * other over a pair of connected non-blocking loopback {@link DatagramChannel}s, driven by a
 * manual loop that calls {@code process()} on both sides until the expected outcome is polled.
 */
class SctpChannelTest {
    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(20);
    private static final Duration PUMP_DEADLINE = Duration.ofSeconds(15);
    private static final PayloadProtocolId PROTOCOL = PayloadProtocolId.of(53);

    /**
     * One channel under test with its polled events and messages, so consuming polls never lose
     * information the assertions need later.
     */
    private static final class Peer implements AutoCloseable {
        final SctpChannel channel;
        final List<SocketEvent> events = new ArrayList<>();
        final List<Message> messages = new ArrayList<>();

        Peer(SctpChannel channel) {
            this.channel = channel;
        }

        /**
         * Processes the transport and drains every pending event and message. Payloads are
         * copied out eagerly: the lend contract invalidates them on the next poll.
         */
        void pump() throws IOException {
            channel.process();
            for (var event = channel.pollEvent(); event.isPresent(); event = channel.pollEvent()) {
                events.add(event.get());
            }
            for (var message = channel.pollMessage(); message.isPresent(); message = channel.pollMessage()) {
                assertTrue(message.get().payload().isReadOnly(),
                        "polled payloads must be lent as read-only buffers");
                messages.add(copied(message.get()));
            }
        }

        boolean sawConnected() {
            return events.stream().anyMatch(event -> event instanceof SocketEvent.Connected);
        }

        @Override
        public void close() {
            channel.close();
        }
    }

    /**
     * Creates two loopback datagram channels connected to each other, in non-blocking mode.
     */
    private static DatagramChannel[] loopbackTransportPair() throws IOException {
        var first = DatagramChannel.open();
        var second = DatagramChannel.open();
        try {
            first.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            second.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            first.connect(second.getLocalAddress());
            second.connect(first.getLocalAddress());
            first.configureBlocking(false);
            second.configureBlocking(false);
            return new DatagramChannel[]{first, second};
        } catch (IOException exception) {
            first.close();
            second.close();
            throw exception;
        }
    }

    /**
     * Returns a builder tuned for fast tests: short timers, no heartbeats, deterministic random
     * material (distinct per name, mirroring the engine test harness).
     */
    private static SctpChannel.Builder.Addressed builderFor(DatagramChannel transport, String name) {
        return SctpChannel.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .retransmissionTimeoutInitial(Duration.ofMillis(100))
                .retransmissionTimeoutMin(Duration.ofMillis(100))
                .retransmissionTimeoutMax(Duration.ofMillis(100))
                .t1InitTimeout(Duration.ofMillis(200))
                .t1CookieTimeout(Duration.ofMillis(200))
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    /**
     * Establishes a connected pair: the first channel opens passively, the second connects; both
     * are pumped until each has polled its {@link SocketEvent.Connected} event.
     */
    private static Peer[] connectedPair() throws Exception {
        var transports = loopbackTransportPair();
        var passive = new Peer(builderFor(transports[0], "A").unconnected());
        try {
            var active = new Peer(builderFor(transports[1], "Z").connect());
            try {
                pumpUntil(() -> passive.sawConnected() && active.sawConnected(), passive, active);
                return new Peer[]{passive, active};
            } catch (Throwable throwable) {
                active.close();
                throw throwable;
            }
        } catch (Throwable throwable) {
            passive.close();
            throw throwable;
        }
    }

    /**
     * Pumps every peer until the condition holds, sleeping briefly between rounds so loopback
     * datagrams get delivered and protocol timers become due.
     */
    private static void pumpUntil(BooleanSupplier condition, Peer... peers)
            throws IOException, InterruptedException {
        var deadline = System.nanoTime() + PUMP_DEADLINE.toNanos();
        while (true) {
            for (var peer : peers) {
                peer.pump();
            }
            if (condition.getAsBoolean()) {
                return;
            }
            if (System.nanoTime() > deadline) {
                fail("condition not reached within " + PUMP_DEADLINE);
            }
            Thread.sleep(1);
        }
    }

    private static byte[] payloadBytes(Message message) {
        var payload = message.payload();
        var bytes = new byte[payload.remaining()];
        payload.get(payload.position(), bytes);
        return bytes;
    }

    /**
     * Copies a lent message so it stays valid after the next poll.
     */
    private static Message copied(Message message) {
        return new Message(message.streamId(), message.payloadProtocol(),
                ByteBuffer.wrap(payloadBytes(message)).asReadOnlyBuffer());
    }

    private static byte[] filledBytes(int size, long seed) {
        var bytes = new byte[size];
        new Random(seed).nextBytes(bytes);
        return bytes;
    }

    @Test
    void connectCompletesHandshakeThroughPolledConnectedEvents() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var peers = connectedPair();
            try (var passive = peers[0]; var active = peers[1]) {
                assertTrue(active.sawConnected(),
                        "the connecting channel must poll a Connected event");
                assertTrue(passive.sawConnected(),
                        "the passive channel must poll a Connected event");
                assertEquals(SocketState.CONNECTED, active.channel.state());
                assertEquals(SocketState.CONNECTED, passive.channel.state());
                assertTrue(active.channel.metrics().isPresent());
                assertTrue(passive.channel.metrics().isPresent());
                assertTrue(active.channel.capabilities().isPresent());
                assertTrue(passive.channel.capabilities().isPresent());
            }
        });
    }

    @Test
    void sendAndPollMessageRoundTripCarriesIdentifiersAndPayload() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var peers = connectedPair();
            try (var passive = peers[0]; var active = peers[1]) {
                var payload = filledBytes(4000, 7);
                active.channel.selectStream(StreamId.of(3)).send(PROTOCOL, ByteBuffer.wrap(payload));
                pumpUntil(() -> !passive.messages.isEmpty(), passive, active);

                var received = passive.messages.getFirst();
                assertEquals(StreamId.of(3), received.streamId());
                assertEquals(PROTOCOL, received.payloadProtocol());
                assertArrayEquals(payload, payloadBytes(received));

                // The lend contract: payloads polled straight off the channel are read-only
                passive.channel.selectStream(StreamId.of(3))
                        .send(PROTOCOL, ByteBuffer.wrap("reply".getBytes()));
                pumpUntil(() -> !active.messages.isEmpty(), passive, active);
                assertArrayEquals("reply".getBytes(), payloadBytes(active.messages.getFirst()));
            }
        });
    }

    @Test
    void sendThrowsResourceExhaustionInsteadOfBlockingWhenTheSendBufferFills() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            // Unconnected: nothing drains the send queue, so it fills deterministically
            try (var channel = builderFor(transports[0], "A")
                    .maxSendBufferSize(4000)
                    .unconnected();
                 var unusedPeerTransport = transports[1]) {
                var stream = channel.selectStream(StreamId.of(1));
                assertThrows(SendException.ResourceExhaustion.class, () -> {
                    for (var i = 0; i < 64; i++) {
                        stream.send(PROTOCOL, ByteBuffer.wrap(new byte[1000]));
                    }
                }, "a full send buffer must throw instead of blocking");
            }
        });
    }

    @Test
    void nextTimeoutIsNoTimeoutWhenIdleAndBoundedWhileTimersRun() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            var passive = new Peer(builderFor(transports[0], "A").unconnected());
            try (passive) {
                // A passive, unconnected channel runs no timers at all
                assertSame(SctpChannel.NO_TIMEOUT, passive.channel.nextTimeout(),
                        "an idle channel must report NO_TIMEOUT, by identity");

                var active = new Peer(builderFor(transports[1], "Z").connect());
                try (active) {
                    // The handshake keeps the T1-init timer running (configured at 200ms)
                    var timeout = active.channel.nextTimeout();
                    assertNotSame(SctpChannel.NO_TIMEOUT, timeout);
                    assertFalse(timeout.isNegative(), "relative timeouts are never negative");
                    assertTrue(timeout.compareTo(Duration.ofMillis(200)) <= 0,
                            "the timeout must not exceed the T1-init timer, was " + timeout);

                    // Once connected and quiescent (heartbeats disabled), both fall idle again
                    pumpUntil(() -> passive.sawConnected() && active.sawConnected(), passive, active);
                    pumpUntil(() -> passive.channel.nextTimeout() == SctpChannel.NO_TIMEOUT
                            && active.channel.nextTimeout() == SctpChannel.NO_TIMEOUT, passive, active);
                }
            }
        });
    }

    @Test
    void lifecycleIdSurfacesDeliveryTrackingThroughPolledEvents() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var peers = connectedPair();
            try (var passive = peers[0]; var active = peers[1]) {
                var lifecycleId = LifecycleId.of(7);
                active.channel.selectStream(StreamId.of(4))
                        .prepareSend(PROTOCOL)
                        .lifecycleId(lifecycleId)
                        .send(ByteBuffer.wrap(filledBytes(3000, 11)));
                pumpUntil(() -> active.events.stream().anyMatch(
                                event -> event instanceof SocketEvent.Lifecycle.End(LifecycleId id)
                                        && id.equals(lifecycleId)),
                        passive, active);

                var lifecycleEvents = active.events.stream()
                        .filter(event -> event instanceof SocketEvent.Lifecycle lifecycle
                                && lifecycle.id().equals(lifecycleId))
                        .toList();
                assertTrue(lifecycleEvents.stream()
                                .anyMatch(event -> event instanceof SocketEvent.Lifecycle.FullySent),
                        "the message must be reported as fully sent");
                assertTrue(lifecycleEvents.stream()
                                .anyMatch(event -> event instanceof SocketEvent.Lifecycle.Delivered),
                        "the message must be reported as delivered");
                assertTrue(lifecycleEvents.getLast() instanceof SocketEvent.Lifecycle.End,
                        "End must close the lifecycle");
            }
        });
    }

    @Test
    void suspendThrowsWhileDataIsQueuedAndSucceedsOnceDrained() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var peers = connectedPair();
            try (var passive = peers[0]; var active = peers[1]) {
                // Far more than the initial congestion window: most of it stays in the send
                // queue, so an immediate suspend must refuse with the highest-priority reason
                active.channel.selectStream(StreamId.of(1))
                        .send(PROTOCOL, ByteBuffer.wrap(filledBytes(100_000, 13)));
                assertThrows(SuspendException.SendQueueNotEmpty.class, active.channel::suspend,
                        "suspend must throw immediately while messages are queued");

                // A failed suspend is non-destructive: keep driving until quiescent
                var state = new SuspendedAssociation[1];
                pumpUntil(() -> {
                    try {
                        state[0] = active.channel.suspend();
                        return true;
                    } catch (SuspendException _) {
                        return false;
                    }
                }, passive, active);

                assertNotNull(state[0]);
                assertEquals(SocketState.CLOSED, active.channel.state());
                active.channel.close(); // idempotent no-op after a successful suspend

                // The peer received the message in full and never noticed the suspension
                assertEquals(1, passive.messages.size());
                assertArrayEquals(filledBytes(100_000, 13), payloadBytes(passive.messages.getFirst()));
                assertEquals(SocketState.CONNECTED, passive.channel.state());
            }
        });
    }

    @Test
    void channelInteroperatesWithBlockingSocketPeer() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            // The blocking socket side owns a classic DatagramSocket; the channel side owns a
            // non-blocking DatagramChannel connected to it over loopback
            var socketTransport = new DatagramSocket(0, InetAddress.getLoopbackAddress());
            var channelTransport = DatagramChannel.open();
            channelTransport.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            channelTransport.configureBlocking(false);
            channelTransport.connect(socketTransport.getLocalSocketAddress());
            socketTransport.connect(channelTransport.getLocalAddress());

            try (var socket = SctpSocket.builder(socketTransport)
                    .name("S")
                    .random(new Random(1))
                    .retransmissionTimeoutInitial(Duration.ofMillis(100))
                    .retransmissionTimeoutMin(Duration.ofMillis(100))
                    .retransmissionTimeoutMax(Duration.ofMillis(100))
                    .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                    .heartbeatInterval(Duration.ZERO)
                    .unconnected()) {
                var channelPeer = new Peer(builderFor(channelTransport, "C").connect());
                try (channelPeer) {
                    pumpUntil(channelPeer::sawConnected, channelPeer);
                    assertEquals(SocketState.CONNECTED, socket.state());

                    // Channel -> socket: the blocking receive absorbs the event loop's sends
                    channelPeer.channel.selectStream(StreamId.of(9))
                            .send(PROTOCOL, ByteBuffer.wrap("from-channel".getBytes()));
                    var atSocket = socket.receive(Duration.ofSeconds(10));
                    assertNotNull(atSocket, "the socket peer must receive the channel's message");
                    assertEquals(StreamId.of(9), atSocket.streamId());
                    assertArrayEquals("from-channel".getBytes(), payloadBytes(atSocket));

                    // Socket -> channel: the manual loop polls the socket's message
                    socket.selectStream(StreamId.of(9))
                            .send(PROTOCOL, ByteBuffer.wrap("from-socket".getBytes()));
                    pumpUntil(() -> !channelPeer.messages.isEmpty(), channelPeer);
                    assertArrayEquals("from-socket".getBytes(),
                            payloadBytes(channelPeer.messages.getFirst()));
                }
            }
        });
    }

    @Test
    void totalBufferedAmountSumsTheStreams() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var peers = connectedPair();
            try (var passive = peers[0]; var active = peers[1]) {
                assertEquals(0, active.channel.totalBufferedAmount());
                // The passive channel is not processed, so the congestion window holds back bytes
                var first = active.channel.selectStream(StreamId.of(1));
                var second = active.channel.selectStream(StreamId.of(2));
                first.send(PROTOCOL, ByteBuffer.wrap(new byte[100_000]));
                second.send(PROTOCOL, ByteBuffer.wrap(new byte[30_000]));
                assertTrue(first.bufferedAmount() > 0);
                assertTrue(second.bufferedAmount() > 0);
                assertEquals(first.bufferedAmount() + second.bufferedAmount(),
                        active.channel.totalBufferedAmount());
            }
        });
    }

    @Test
    void builderRejectsBlockingAndUnconnectedTransports() throws IOException {
        try (var blocking = DatagramChannel.open()) {
            blocking.bind(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0));
            blocking.connect(blocking.getLocalAddress());
            assertThrows(IllegalArgumentException.class, () -> SctpChannel.builder(blocking),
                    "a blocking transport must be rejected");
        }
        try (var unconnected = DatagramChannel.open()) {
            unconnected.configureBlocking(false);
            assertThrows(IllegalArgumentException.class, () -> SctpChannel.builder(unconnected),
                    "an unconnected datagram transport must be rejected");
        }
        var closed = DatagramChannel.open();
        closed.close();
        assertThrows(IllegalArgumentException.class, () -> SctpChannel.builder(closed),
                "a closed transport must be rejected");
    }
}
