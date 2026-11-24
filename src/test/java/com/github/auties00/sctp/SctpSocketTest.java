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

import com.github.auties00.sctp.exception.AssociationAbortedException;
import com.github.auties00.sctp.exception.SendException;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for the public blocking {@link SctpSocket}: two sockets talk to each other
 * over a pair of connected loopback {@link DatagramSocket}s, exercising the builder, the blocking
 * send/receive surface, streaming sends, stream resets, suspend/resume and abortive closure.
 */
class SctpSocketTest {
    private static final Duration TEST_TIMEOUT = Duration.ofSeconds(20);
    private static final Duration CONNECT_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration RECEIVE_TIMEOUT = Duration.ofSeconds(10);
    private static final PayloadProtocolId PROTOCOL = PayloadProtocolId.of(53);

    /**
     * Creates two loopback datagram sockets connected to each other.
     */
    private static DatagramSocket[] loopbackTransportPair() throws IOException {
        var first = new DatagramSocket(0, InetAddress.getLoopbackAddress());
        var second = new DatagramSocket(0, InetAddress.getLoopbackAddress());
        first.connect(second.getLocalSocketAddress());
        second.connect(first.getLocalSocketAddress());
        return new DatagramSocket[]{first, second};
    }

    /**
     * Returns a builder tuned for fast tests: short timers, no heartbeats, deterministic random
     * material (distinct per name, mirroring the engine test harness).
     */
    private static SctpSocket.Builder.Addressed builderFor(DatagramSocket transport, String name) {
        return SctpSocket.builder(transport)
                .name(name)
                .random(new Random(name.hashCode()))
                .retransmissionTimeoutInitial(Duration.ofMillis(100))
                .retransmissionTimeoutMin(Duration.ofMillis(100))
                .retransmissionTimeoutMax(Duration.ofMillis(100))
                .delayedAcknowledgementMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO);
    }

    /**
     * Establishes a connected pair: the first socket opens passively, the second connects.
     */
    private static SctpSocket[] connectedPair() throws Exception {
        var transports = loopbackTransportPair();
        var passive = builderFor(transports[0], "A").unconnected();
        try {
            var active = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT);
            return new SctpSocket[]{passive, active};
        } catch (Throwable throwable) {
            passive.close();
            throw throwable;
        }
    }

    /**
     * Binds a loopback datagram socket to the given port, retrying briefly: the port of a just
     * closed socket may be released asynchronously.
     */
    private static DatagramSocket rebind(int port) throws IOException, InterruptedException {
        IOException lastFailure = null;
        for (var attempt = 0; attempt < 100; attempt++) {
            try {
                return new DatagramSocket(port, InetAddress.getLoopbackAddress());
            } catch (IOException exception) {
                lastFailure = exception;
                Thread.sleep(20);
            }
        }
        throw lastFailure;
    }

    private static byte[] payloadBytes(Message message) {
        var payload = message.payload();
        var bytes = new byte[payload.remaining()];
        payload.get(payload.position(), bytes);
        return bytes;
    }

    private static byte[] filledBytes(int size, long seed) {
        var bytes = new byte[size];
        new Random(seed).nextBytes(bytes);
        return bytes;
    }

    @Test
    void connectCompletesHandshakeAgainstPassiveOpen() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                assertEquals(SocketState.CONNECTED, active.state());
                assertEquals(SocketState.CONNECTED, passive.state());
                assertTrue(active.metrics().isPresent());
                assertTrue(passive.metrics().isPresent());
                assertTrue(active.capabilities().isPresent());
                assertTrue(passive.capabilities().isPresent());
            }
        });
    }

    @Test
    void unconnectedSocketStartsClosedAndAcceptsPassiveOpen() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            try (var passive = builderFor(transports[0], "A").unconnected()) {
                assertEquals(SocketState.CLOSED, passive.state());
                try (var active = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                    assertEquals(SocketState.CONNECTED, passive.state());
                    active.selectStream(StreamId.of(1))
                            .send(PROTOCOL, ByteBuffer.wrap("hello".getBytes()));
                    var received = passive.receive(RECEIVE_TIMEOUT);
                    assertNotNull(received);
                    assertArrayEquals("hello".getBytes(), payloadBytes(received));
                }
            }
        });
    }

    @Test
    void sendAndReceiveRoundTripCarriesIdentifiersAndPayload() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var payload = filledBytes(1000, 7);
                active.selectStream(StreamId.of(3)).send(PROTOCOL, ByteBuffer.wrap(payload));
                var received = passive.receive();
                assertEquals(StreamId.of(3), received.streamId());
                assertEquals(PROTOCOL, received.payloadProtocol());
                assertTrue(received.payload().isReadOnly(),
                        "received payloads must be lent as read-only buffers");
                assertArrayEquals(payload, payloadBytes(received));

                // And the other direction, closing the loop through Message
                var reply = passive.selectStream(StreamId.of(3))
                        .message(PROTOCOL, ByteBuffer.wrap("reply".getBytes()));
                passive.send(reply);
                var replyReceived = active.receive(RECEIVE_TIMEOUT);
                assertNotNull(replyReceived);
                assertArrayEquals("reply".getBytes(), payloadBytes(replyReceived));

                // A received message carries the handle of the stream it arrived on, closing the
                // receive->reply loop without raw ids
                var handle = received.stream();
                assertEquals(StreamId.of(3), handle.id());
                handle.send(PROTOCOL, ByteBuffer.wrap("via-handle".getBytes()));
                var viaHandle = active.receive(RECEIVE_TIMEOUT);
                assertNotNull(viaHandle);
                assertArrayEquals("via-handle".getBytes(), payloadBytes(viaHandle));

                // Application-constructed messages are not bound to an endpoint
                assertThrows(IllegalStateException.class, reply::stream);
            }
        });
    }

    @Test
    void oversizedReceivedMessageAbortsBothEnds() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            try (var passive = builderFor(transports[0], "A").maxReceivedMessageSize(1000).unconnected();
                 var active = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                active.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap(new byte[3000]));
                var local = assertThrows(AssociationAbortedException.class, passive::receive);
                assertEquals(ErrorKind.PROTOCOL_VIOLATION, local.kind());
                // The ABORT reaches the sender before the receiver releases its transport
                var remote = assertThrows(AssociationAbortedException.class, () -> active.receive(RECEIVE_TIMEOUT));
                assertEquals(ErrorKind.PEER_REPORTED, remote.kind(), remote.getMessage());
                assertTrue(remote.causeCodes().contains(13), "Protocol Violation cause: " + remote.causeCodes());
            }
        });
    }

    @Test
    void receiveReturnsNullOnTimeout() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                assertNull(active.receive(Duration.ofMillis(100)));
                assertNull(passive.receive(Duration.ofMillis(100)));
            }
        });
    }

    @Test
    void blockingSendAppliesBackpressureUntilEverythingIsDelivered() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            try (var passive = builderFor(transports[0], "A").unconnected();
                 var active = builderFor(transports[1], "Z")
                         .maxSendBufferSize(6000)
                         .perStreamSendQueueLimit(6000)
                         .connect(CONNECT_TIMEOUT)) {
                var messageCount = 20;
                var messageSize = 2000;
                var received = new CompletableFuture<List<byte[]>>();
                Thread.ofVirtual().start(() -> {
                    try {
                        var collected = new ArrayList<byte[]>();
                        for (var i = 0; i < messageCount; i++) {
                            collected.add(payloadBytes(passive.receive()));
                        }
                        received.complete(collected);
                    } catch (Throwable throwable) {
                        received.completeExceptionally(throwable);
                    }
                });
                var stream = active.selectStream(StreamId.of(1));
                for (var i = 0; i < messageCount; i++) {
                    var payload = new byte[messageSize];
                    java.util.Arrays.fill(payload, (byte) i);
                    // Far more than maxSendBufferSize in total: blocks until space frees up
                    stream.send(PROTOCOL, ByteBuffer.wrap(payload));
                }
                var collected = received.get(15, TimeUnit.SECONDS);
                assertEquals(messageCount, collected.size());
                for (var i = 0; i < messageCount; i++) {
                    assertEquals(messageSize, collected.get(i).length);
                    assertEquals((byte) i, collected.get(i)[0],
                            "ordered stream must deliver messages in send order");
                }
            }
        });
    }

    @Test
    void trySendAcceptsAndDeliversWhenTheSendBufferHasSpace() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var payload = filledBytes(1_000, 29);
                var accepted = active.selectStream(StreamId.of(2))
                        .prepareSend(PROTOCOL)
                        .ordered(false)
                        .trySend(ByteBuffer.wrap(payload));
                assertTrue(accepted, "a fresh socket must accept a best-effort send");
                var received = passive.receive(RECEIVE_TIMEOUT);
                assertNotNull(received);
                assertEquals(StreamId.of(2), received.streamId());
                assertEquals(PROTOCOL, received.payloadProtocol());
                assertArrayEquals(payload, payloadBytes(received));
            }
        });
    }

    @Test
    void trySendDropsInsteadOfBlockingWhenTheSendBufferIsFull() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            try (var passive = builderFor(transports[0], "A")
                         .maxReceiverWindowBufferSize(10_000)
                         .unconnected();
                 var active = builderFor(transports[1], "Z")
                         .maxSendBufferSize(6_000)
                         .perStreamSendQueueLimit(6_000)
                         .maxRetransmissions(1_000)
                         .connect(CONNECT_TIMEOUT)) {
                // The peer never retrieves its messages, so its receive window closes and the
                // active socket's tiny send buffer stops draining; a best-effort sender must
                // then observe a drop instead of blocking (the preemptive timeout of this test
                // is what proves no trySend call ever blocked)
                var request = active.selectStream(StreamId.of(1)).prepareSend(PROTOCOL);
                var accepted = 0;
                var dropped = false;
                while (!dropped && accepted < 200) {
                    if (request.trySend(ByteBuffer.wrap(filledBytes(2_000, accepted)))) {
                        accepted++;
                    } else {
                        dropped = true;
                    }
                }
                assertTrue(dropped, "trySend must drop once the send buffer is full");
                assertTrue(accepted >= 3,
                        "the send buffer must accept at least its own capacity before dropping");
                // Every accepted message round-trips intact once the peer starts retrieving,
                // and the dropped message was never enqueued, so nothing arrives after them
                for (var i = 0; i < accepted; i++) {
                    var received = passive.receive(RECEIVE_TIMEOUT);
                    assertNotNull(received);
                    assertArrayEquals(filledBytes(2_000, i), payloadBytes(received));
                }
                assertNull(passive.receive(Duration.ofMillis(200)),
                        "a dropped message must never be delivered");
            }
        });
    }

    @Test
    void trySendStillThrowsForInvalidMessages() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            try (var passive = builderFor(transports[0], "A").unconnected();
                 var active = builderFor(transports[1], "Z")
                         .maxMessageSize(1_000)
                         .connect(CONNECT_TIMEOUT)) {
                var request = active.selectStream(StreamId.of(1)).prepareSend(PROTOCOL);
                assertThrows(SendException.MessageTooLarge.class,
                        () -> request.trySend(ByteBuffer.wrap(filledBytes(2_000, 43))),
                        "an oversized message must be rejected, not dropped");
                assertThrows(SendException.EmptyPayload.class,
                        () -> request.trySend(ByteBuffer.allocate(0)),
                        "an empty message must be rejected, not dropped");
                assertEquals(SocketState.CONNECTED, passive.state());
            }
        });
    }

    @Test
    void trySendStillThrowsWhileTheSocketIsShuttingDown() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            var passive = builderFor(transports[0], "A").unconnected();
            try (var active = builderFor(transports[1], "Z")
                    .maxRetransmissions(1_000)
                    .connect(CONNECT_TIMEOUT)) {
                // Retire the peer silently: it stops responding without any wire traffic, so
                // the message sent below stays unacknowledged forever and the shutdown can
                // never progress past its data-draining phase
                passive.suspend(Duration.ofSeconds(10));
                var stream = active.selectStream(StreamId.of(1));
                stream.send(PROTOCOL, ByteBuffer.wrap("pinned".getBytes()));
                var shutdownOutcome = new CompletableFuture<Throwable>();
                Thread.ofVirtual().start(() -> {
                    try {
                        active.shutdown(Duration.ofSeconds(15));
                        shutdownOutcome.complete(null);
                    } catch (Throwable throwable) {
                        shutdownOutcome.complete(throwable);
                    }
                });
                var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (active.state() != SocketState.SHUTTING_DOWN
                        && System.nanoTime() < deadline) {
                    Thread.sleep(10);
                }
                assertEquals(SocketState.SHUTTING_DOWN, active.state());
                var request = stream.prepareSend(PROTOCOL);
                assertThrows(SendException.ShuttingDown.class,
                        () -> request.trySend(ByteBuffer.wrap("late".getBytes())),
                        "a send during the shutdown must be rejected, not dropped");
                // Closing the socket abortively releases the parked shutdown call
                active.close();
                assertNull(shutdownOutcome.get(10, TimeUnit.SECONDS));
            } finally {
                passive.close();
            }
        });
    }

    @Test
    void sendTrackedReportsDelivered() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var outcome = active.selectStream(StreamId.of(2))
                        .prepareSend(PROTOCOL)
                        .sendTracked(ByteBuffer.wrap(filledBytes(4000, 11)));
                assertEquals(SendOutcome.DELIVERED, outcome);
                assertNotNull(passive.receive(RECEIVE_TIMEOUT));
            }
        });
    }

    @Test
    void streamingSendDeliversOneMultiFragmentMessage() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var payload = filledBytes(50_000, 13);
                active.selectStream(StreamId.of(5))
                        .prepareSend(PROTOCOL)
                        .send(new ByteArrayInputStream(payload));
                var received = passive.receive(RECEIVE_TIMEOUT);
                assertNotNull(received);
                assertEquals(StreamId.of(5), received.streamId());
                assertArrayEquals(payload, payloadBytes(received),
                        "the streamed payload must arrive as one message");
            }
        });
    }

    @Test
    void openStreamDeliversOneMultiFragmentMessageOnClose() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var payload = filledBytes(30_000, 17);
                try (var output = active.selectStream(StreamId.of(6))
                        .prepareSend(PROTOCOL)
                        .openStream()) {
                    // Write in odd-sized slices to exercise the internal fragment buffering
                    var offset = 0;
                    while (offset < payload.length) {
                        var sliceLength = Math.min(777, payload.length - offset);
                        output.write(payload, offset, sliceLength);
                        offset += sliceLength;
                    }
                }
                var received = passive.receive(RECEIVE_TIMEOUT);
                assertNotNull(received);
                assertArrayEquals(payload, payloadBytes(received),
                        "the written payload must arrive as one message on close");
            }
        });
    }

    @Test
    void streamingSendFailureAbandonsMessageAndKeepsAssociationUsable() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var failing = new InputStream() {
                    private int produced;

                    @Override
                    public int read() throws IOException {
                        var bytes = new byte[1];
                        return read(bytes, 0, 1) < 0 ? -1 : bytes[0] & 0xFF;
                    }

                    @Override
                    public int read(byte[] bytes, int offset, int length) throws IOException {
                        if (produced >= 5000) {
                            throw new IOException("payload source failed");
                        }
                        var count = Math.min(length, 5000 - produced);
                        java.util.Arrays.fill(bytes, offset, offset + count, (byte) 0x42);
                        produced += count;
                        return count;
                    }
                };
                var stream = active.selectStream(StreamId.of(5));
                assertThrows(IOException.class,
                        () -> stream.prepareSend(PROTOCOL).send(failing));
                assertEquals(SocketState.CONNECTED, active.state(),
                        "a failed streaming send must not kill the association");

                // The peer skips the abandoned message and delivers the next one on the stream
                stream.send(PROTOCOL, ByteBuffer.wrap("after".getBytes()));
                var received = passive.receive(RECEIVE_TIMEOUT);
                assertNotNull(received, "the message after the abandoned one must be delivered");
                assertArrayEquals("after".getBytes(), payloadBytes(received));
            }
        });
    }

    @Test
    void streamResetRoundTripNotifiesPeerAndRestartsStream() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            var resetStreams = new CopyOnWriteArrayList<StreamId>();
            var resetSeen = new CountDownLatch(1);
            try (var passive = builderFor(transports[0], "A")
                    .onIncomingStreamsReset(streams -> {
                        streams.forEach(stream -> resetStreams.add(stream.id()));
                        resetSeen.countDown();
                    })
                    .unconnected();
                 var active = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                var stream = active.selectStream(StreamId.of(7));
                stream.send(PROTOCOL, ByteBuffer.wrap("before".getBytes()));
                assertNotNull(passive.receive(RECEIVE_TIMEOUT));

                stream.reset();
                assertTrue(resetSeen.await(10, TimeUnit.SECONDS),
                        "the peer must observe the incoming stream reset");
                assertTrue(resetStreams.contains(StreamId.of(7)));

                // The stream keeps working after the reset, with restarted sequence numbers
                stream.send(PROTOCOL, ByteBuffer.wrap("after".getBytes()));
                var received = passive.receive(RECEIVE_TIMEOUT);
                assertNotNull(received);
                assertArrayEquals("after".getBytes(), payloadBytes(received));
            }
        });
    }

    @Test
    void suspendCapturesStateAndResumeContinuesTrafficOverFreshTransport() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            var suspendable = builderFor(transports[0], "A").unconnected();
            try (var peer = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                // Traffic in both directions before the suspension
                peer.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("one".getBytes()));
                assertArrayEquals("one".getBytes(), payloadBytes(suspendable.receive(RECEIVE_TIMEOUT)));
                suspendable.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("two".getBytes()));
                assertArrayEquals("two".getBytes(), payloadBytes(peer.receive(RECEIVE_TIMEOUT)));

                var localPort = transports[0].getLocalPort();
                var remote = transports[1].getLocalSocketAddress();
                var state = suspendable.suspend(Duration.ofSeconds(10));
                assertEquals(SocketState.CLOSED, suspendable.state());
                suspendable.close(); // idempotent no-op after a successful suspend

                // Resume over a fresh transport bound to the same loopback port. The old
                // transport's port is released asynchronously (its reader thread may still be
                // unblocking from receive), so retry the bind briefly.
                var freshTransport = rebind(localPort);
                freshTransport.connect(remote);
                try (var resumed = builderFor(freshTransport, "A2").resume(state)) {
                    assertEquals(SocketState.CONNECTED, resumed.state());

                    resumed.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("three".getBytes()));
                    assertArrayEquals("three".getBytes(), payloadBytes(peer.receive(RECEIVE_TIMEOUT)));
                    peer.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("four".getBytes()));
                    assertArrayEquals("four".getBytes(), payloadBytes(resumed.receive(RECEIVE_TIMEOUT)));
                }
            } finally {
                suspendable.close();
            }
        });
    }

    @Test
    void suspendedAssociationSurvivesSerializationAndResumesOverFreshTransport() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            var suspendable = builderFor(transports[0], "A").unconnected();
            try (var peer = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                // Traffic in both directions before the suspension
                peer.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("one".getBytes()));
                assertArrayEquals("one".getBytes(), payloadBytes(suspendable.receive(RECEIVE_TIMEOUT)));
                suspendable.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("two".getBytes()));
                assertArrayEquals("two".getBytes(), payloadBytes(peer.receive(RECEIVE_TIMEOUT)));

                var localPort = transports[0].getLocalPort();
                var remote = transports[1].getLocalSocketAddress();
                var suspended = suspendable.suspend(Duration.ofSeconds(10));

                // Java-to-Java transfer: the capture crosses process boundaries through plain
                // object serialization, and the resumed socket works from the deserialized copy
                var sink = new ByteArrayOutputStream();
                try (var output = new ObjectOutputStream(sink)) {
                    output.writeObject(suspended);
                }
                SuspendedAssociation deserialized;
                try (var input = new ObjectInputStream(
                        new ByteArrayInputStream(sink.toByteArray()))) {
                    deserialized = (SuspendedAssociation) input.readObject();
                }
                assertEquals(suspended, deserialized);

                // Resume from the DESERIALIZED capture over a fresh transport bound to the same
                // loopback port (released asynchronously, so retry the bind briefly)
                var freshTransport = rebind(localPort);
                freshTransport.connect(remote);
                try (var resumed = builderFor(freshTransport, "A2").resume(deserialized)) {
                    assertEquals(SocketState.CONNECTED, resumed.state());

                    resumed.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("three".getBytes()));
                    assertArrayEquals("three".getBytes(), payloadBytes(peer.receive(RECEIVE_TIMEOUT)));
                    peer.selectStream(StreamId.of(1)).send(PROTOCOL, ByteBuffer.wrap("four".getBytes()));
                    assertArrayEquals("four".getBytes(), payloadBytes(resumed.receive(RECEIVE_TIMEOUT)));
                }
            } finally {
                suspendable.close();
            }
        });
    }

    @Test
    void peerCloseSurfacesAsAssociationAbortedOnBlockedReceive() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var outcome = new CompletableFuture<Throwable>();
                Thread.ofVirtual().start(() -> {
                    try {
                        passive.receive();
                        outcome.complete(null);
                    } catch (Throwable throwable) {
                        outcome.complete(throwable);
                    }
                });
                Thread.sleep(100); // let the receiver block
                active.close();    // sends an ABORT to the peer
                var thrown = outcome.get(10, TimeUnit.SECONDS);
                var aborted = assertInstanceOf(AssociationAbortedException.class, thrown,
                        "a blocked receive must observe the peer's abort");
                assertEquals(ErrorKind.PEER_REPORTED, aborted.kind());

                // And every subsequent blocking call keeps throwing
                assertThrows(AssociationAbortedException.class, passive::receive);
            }
        });
    }

    @Test
    void peerShutdownSurfacesAsAShutdownOnBlockedReceive() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var outcome = new CompletableFuture<Throwable>();
                Thread.ofVirtual().start(() -> {
                    try {
                        passive.receive();
                        outcome.complete(null);
                    } catch (Throwable throwable) {
                        outcome.complete(throwable);
                    }
                });
                Thread.sleep(100); // let the receiver block
                active.shutdown(Duration.ofSeconds(10));
                var thrown = outcome.get(10, TimeUnit.SECONDS);
                var ended = assertInstanceOf(AssociationAbortedException.class, thrown,
                        "a blocked receive must observe the peer's shutdown");
                assertTrue(ended.isShutdown(), "a SHUTDOWN is reported as one, not as an abort");
                assertEquals(ErrorKind.NOT_CONNECTED, ended.kind());
                var again = assertThrows(AssociationAbortedException.class, passive::receive);
                assertTrue(again.isShutdown());
                var initiator = assertThrows(AssociationAbortedException.class, active::receive);
                assertTrue(initiator.isShutdown(), "the side that shut down sees the same");
            }
        });
    }

    @Test
    void abortAndCloseAreNoShutdown() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                active.close();
                var closed = assertThrows(AssociationAbortedException.class, active::receive);
                assertTrue(!closed.isShutdown(), "a local abortive close is no shutdown");
                var aborted = assertThrows(AssociationAbortedException.class,
                        () -> passive.receive(RECEIVE_TIMEOUT));
                assertTrue(!aborted.isShutdown(), "the peer's abort is no shutdown");
            }
        });
    }

    @Test
    void streamingSendProceedsWithMessagesQueuedBehindItOnTheSameStream() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var sockets = connectedPair();
            try (var passive = sockets[0]; var active = sockets[1]) {
                var stream = active.selectStream(StreamId.of(4));
                var streamed = filledBytes(60_000, 19);
                var behind = filledBytes(100_000, 23);
                try (var output = stream.prepareSend(PROTOCOL).openStream()) {
                    output.write(streamed, 0, 20_000);
                    // Enqueue a whole message on the same stream, behind the open streaming
                    // message. It cannot transmit until the streaming message ends, and it must
                    // not stall the streaming pushes either (regression: a capacity gate on the
                    // stream's total buffered amount deadlocked this exact sequence)
                    stream.send(PROTOCOL, ByteBuffer.wrap(behind));
                    output.write(streamed, 20_000, streamed.length - 20_000);
                }
                var first = passive.receive(RECEIVE_TIMEOUT);
                assertNotNull(first);
                assertArrayEquals(streamed, payloadBytes(first),
                        "the streamed message must be delivered first on the ordered stream");
                var second = passive.receive(RECEIVE_TIMEOUT);
                assertNotNull(second);
                assertArrayEquals(behind, payloadBytes(second),
                        "the message enqueued behind the streaming send must follow it");
            }
        });
    }

    @Test
    void unretrievedMessagesCloseTheAdvertisedReceiveWindow() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            try (var passive = builderFor(transports[0], "A")
                         .maxReceiverWindowBufferSize(50_000)
                         .unconnected();
                 var active = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                // Four messages sit reassembled but unretrieved on the peer: they must keep
                // counting against the advertised receive window (a_rwnd), throttling the sender
                // (regression: the socket eagerly drained the engine's queue into an unbounded
                // local one, snapping the advertised window back to full)
                var stream = active.selectStream(StreamId.of(1));
                for (var i = 0; i < 4; i++) {
                    stream.send(PROTOCOL, ByteBuffer.wrap(filledBytes(10_000, i)));
                }
                // Watermark is 0.9 * 50_000 = 45_000; with 40_000 unretrieved bytes the SACKs
                // must advertise at most 5_000
                var window = awaitPeerWindow(active, w -> w <= 5_000);
                assertTrue(window <= 5_000,
                        "the advertised window must shrink while messages are unretrieved, was "
                                + window);

                // Retrieving the messages reopens the window on the following SACK
                for (var i = 0; i < 4; i++) {
                    assertNotNull(passive.receive(RECEIVE_TIMEOUT));
                }
                stream.send(PROTOCOL, ByteBuffer.wrap(filledBytes(1_000, 99)));
                assertNotNull(passive.receive(RECEIVE_TIMEOUT));
                window = awaitPeerWindow(active, w -> w >= 40_000);
                assertTrue(window >= 40_000,
                        "the advertised window must reopen once messages are retrieved, was "
                                + window);
            }
        });
    }

    /**
     * Polls the socket's metrics until the peer's advertised receiver window satisfies the
     * predicate or ten seconds elapse, returning the last observed value.
     */
    private static long awaitPeerWindow(SctpSocket socket,
                                        java.util.function.LongPredicate condition)
            throws InterruptedException {
        var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        var window = Long.MIN_VALUE;
        while (System.nanoTime() < deadline) {
            window = socket.metrics().orElseThrow().peerReceiverWindowBytes();
            if (condition.test(window)) {
                break;
            }
            Thread.sleep(20);
        }
        return window;
    }

    @Test
    void suspendCompletesWhenAnotherThreadRetrievesTheLastMessage() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            var suspendable = builderFor(transports[0], "A").unconnected();
            try (var peer = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                peer.selectStream(StreamId.of(1))
                        .send(PROTOCOL, ByteBuffer.wrap("pending".getBytes()));
                // Let the message arrive and its SACK go out, so the unretrieved message is the
                // only remaining suspend blocker
                Thread.sleep(500);
                var suspended = new CompletableFuture<SuspendedAssociation>();
                Thread.ofVirtual().start(() -> {
                    try {
                        suspended.complete(suspendable.suspend(Duration.ofSeconds(15)));
                    } catch (Throwable throwable) {
                        suspended.completeExceptionally(throwable);
                    }
                });
                Thread.sleep(200); // let the suspender park on the condition
                assertNotNull(suspendable.receive(RECEIVE_TIMEOUT));
                // Retrieving the last message completes quiescence: suspend must return
                // promptly (regression: receive() never signaled the suspender, which slept
                // through its whole timeout)
                var state = suspended.get(5, TimeUnit.SECONDS);
                assertNotNull(state);
            } finally {
                suspendable.close();
            }
        });
    }

    @Test
    void associationDeathReleasesTheTransport() {
        assertTimeoutPreemptively(TEST_TIMEOUT, () -> {
            var transports = loopbackTransportPair();
            var passive = builderFor(transports[0], "A").unconnected();
            try (var active = builderFor(transports[1], "Z").connect(CONNECT_TIMEOUT)) {
                active.close(); // sends an ABORT: the passive association dies
                var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                while (!transports[0].isClosed() && System.nanoTime() < deadline) {
                    Thread.sleep(20);
                }
                assertTrue(transports[0].isClosed(),
                        "a dead socket must release its transport without waiting for close()");
            } finally {
                passive.close();
            }
        });
    }

    @Test
    void builderRejectsUnconnectedTransports() throws IOException {
        try (var unconnected = new DatagramSocket(0, InetAddress.getLoopbackAddress())) {
            assertThrows(IllegalArgumentException.class, () -> SctpSocket.builder(unconnected));
        }
        var closed = new DatagramSocket(0, InetAddress.getLoopbackAddress());
        closed.close();
        assertThrows(IllegalArgumentException.class, () -> SctpSocket.builder(closed));
    }

    @Test
    void builderRejectsImplementationsWithoutMintableCookieSignature() throws IOException {
        // This test used to pass USRSCTP, which was rejected before SctpImplementation became
        // signature-based; USRSCTP is mintable now, so the only rejected identity is UNKNOWN,
        // whose signature of zero names no cookie prefix to mint.
        var transports = loopbackTransportPair();
        try {
            var builder = builderFor(transports[0], "A")
                    .implementation(SctpImplementation.UNKNOWN);
            assertThrows(IllegalArgumentException.class, builder::unconnected,
                    "an implementation whose cookie signature cannot be minted must be rejected");
        } finally {
            transports[0].close();
            transports[1].close();
        }
    }
}
