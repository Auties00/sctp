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

package com.github.auties00.sctp.support;

import com.github.auties00.sctp.exception.SuspendException;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.association.Socket;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashSet;
import java.util.Optional;
import java.util.Random;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnClosed;
import static com.github.auties00.sctp.support.EventAssertions.expectOnConnected;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * Shared test harness for the two-peer socket integration tests, ported from the top-of-file
 * helper functions of {@code socket/socket_tests.rs}.
 *
 * <p>Sockets are built with {@link #createSocket(String, SctpOptions)}, which mirrors the Rust
 * {@code Socket::new(name, &options)} by constructing the internal
 * {@link com.github.auties00.sctp.association.Socket} directly with a deterministic
 * {@link java.util.Random} seeded with {@code name.hashCode()}, so that two differently named
 * sockets (e.g. {@code "A"} and {@code "Z"}) draw distinct verification tags and initial TSNs,
 * while every test run remains reproducible.
 */
public final class SocketTestHarness {
    private SocketTestHarness() {
        throw new UnsupportedOperationException("SocketTestHarness is a utility class");
    }

    /**
     * Compares two collections for equality ignoring element order (Rust {@code unordered_eq}):
     * both are converted to sets (so duplicates collapse, exactly as in the Rust helper) and the
     * sets are compared.
     *
     * @param a   the first collection
     * @param b   the second collection
     * @param <T> the element type
     * @return true if both collections contain the same set of elements
     */
    public static <T> boolean unorderedEq(Collection<? extends T> a, Collection<? extends T> b) {
        return new HashSet<>(a).equals(new HashSet<>(b));
    }

    /**
     * Copies a message payload out of its (possibly read-only) buffer so that its bytes can be
     * compared with the plain array assertions the ported tests use. The buffer's position and
     * limit are left untouched.
     *
     * @param payload the payload buffer, as returned by
     *                {@link com.github.auties00.sctp.Message#payload()}
     * @return the remaining bytes of the buffer, as a new array
     */
    public static byte[] toArray(ByteBuffer payload) {
        var bytes = new byte[payload.remaining()];
        payload.get(payload.position(), bytes);
        return bytes;
    }

    /**
     * Returns the options every socket test starts from (Rust {@code default_options}): the
     * library defaults with RTO min/initial/max all at 100 ms, the delayed ack timeout at 10 ms,
     * heartbeats disabled and the default per-stream buffered-amount-low threshold raised to
     * 1_800_000 bytes.
     *
     * @return the default socket test options
     */
    public static SctpOptions defaultOptions() {
        return SctpOptions.builder()
                .defaultStreamBufferedAmountLowThreshold(1_800_000)
                .rtoMin(Duration.ofMillis(100))
                .rtoInitial(Duration.ofMillis(100))
                .rtoMax(Duration.ofMillis(100))
                .delayedAckMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO)
                .build();
    }

    /**
     * Creates a socket with {@link #defaultOptions()} (Rust
     * {@code Socket::new(name, &default_options())}).
     *
     * @param name the name of the socket, used only for logging
     * @return the new socket
     */
    public static Socket createSocket(String name) {
        return createSocket(name, defaultOptions());
    }

    /**
     * Creates a socket with the given options (Rust {@code Socket::new(name, &options)}).
     *
     * <p>The socket's random material is drawn from a deterministic {@link Random} seeded with
     * {@code name.hashCode()}, making test runs reproducible while keeping differently named
     * peers' verification tags and initial TSNs distinct.
     *
     * @param name    the name of the socket, used only for logging
     * @param options the socket options
     * @return the new socket
     */
    public static Socket createSocket(String name, SctpOptions options) {
        return new Socket(name, options, new Random(name.hashCode()));
    }

    /**
     * Exchanges packets between the two sockets until both are quiescent (Rust
     * {@code exchange_packets}).
     *
     * <p>Each socket's events are polled in turn: {@link SocketEvent.SendPacket} events are routed
     * to the peer via {@link Socket#handleInput(byte[])}, while every other event is collected.
     * When neither socket has a pending event, both clocks are advanced to the earlier of the two
     * {@link Socket#pollTimeout()} values; the loop ends when no event is pending and no timer is
     * armed.
     *
     * @param socketA the first socket
     * @param socketZ the second socket
     * @return the non-packet events collected from each socket, in order of occurrence
     */
    public static ExchangeResult exchangePackets(Socket socketA, Socket socketZ) {
        var eventsA = new ArrayDeque<SocketEvent>();
        var eventsZ = new ArrayDeque<SocketEvent>();
        while (true) {
            var again = false;
            var eventA = socketA.pollEvent();
            if (eventA.isPresent()) {
                if (eventA.get() instanceof SocketEvent.SendPacket(var packet)) {
                    socketZ.handleInput(packet);
                } else {
                    eventsA.addLast(eventA.get());
                }
                again = true;
            }
            var eventZ = socketZ.pollEvent();
            if (eventZ.isPresent()) {
                if (eventZ.get() instanceof SocketEvent.SendPacket(var packet)) {
                    socketA.handleInput(packet);
                } else {
                    eventsZ.addLast(eventZ.get());
                }
                again = true;
            }
            if (!again) {
                var timeoutA = socketA.pollTimeout();
                var timeoutZ = socketZ.pollTimeout();
                var timeout = timeoutA.compareTo(timeoutZ) <= 0 ? timeoutA : timeoutZ;
                if (!timeout.equals(SocketTime.infiniteFuture())) {
                    socketA.advanceTime(timeout);
                    socketZ.advanceTime(timeout);
                    again = true;
                }
            }

            if (!again) {
                return new ExchangeResult(eventsA, eventsZ);
            }
        }
    }

    /**
     * Performs the full four-way handshake between the two sockets (Rust {@code connect_sockets}),
     * asserting each hop and that both sockets end up {@link SocketState#CONNECTED} with no
     * further pending events.
     *
     * @param socketA the connecting socket
     * @param socketZ the peer socket
     */
    public static void connectSockets(Socket socketA, Socket socketZ) {
        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> COOKIE_ECHO -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectOnConnected(socketZ.pollEvent());
        // A <- COOKIE_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnConnected(socketA.pollEvent());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());
    }

    /**
     * Hands the state of {@code fromSocket} over to {@code toSocket} (Rust
     * {@code handover_socket}): asserts that {@code fromSocket} is ready for handover and that
     * {@code toSocket} is closed, snapshots-and-closes the former and restores the latter,
     * asserting the {@link SocketEvent.Closed} and {@link SocketEvent.Connected} events emitted
     * along the way (unless the source socket was already closed).
     *
     * @param fromSocket the socket whose state is captured and closed
     * @param toSocket   the closed socket restored from the captured state
     */
    public static void handoverSocket(Socket fromSocket, Socket toSocket) {
        assertEquals(SocketState.CLOSED, toSocket.state());
        expectNoEvent(fromSocket.pollEvent());
        assertTrue(fromSocket.handoverReadiness().isReady());
        var isClosed = fromSocket.state() == SocketState.CLOSED;

        SuspendedAssociation handoverState;
        try {
            handoverState = fromSocket.handoverStateAndClose();
        } catch (SuspendException exception) {
            handoverState = fail(exception); // .unwrap()
        }

        if (!isClosed) {
            expectOnClosed(fromSocket.pollEvent());
        }
        expectNoEvent(fromSocket.pollEvent());

        toSocket.restoreFromState(handoverState); // .unwrap(): throws unchecked when not closed
        if (!isClosed) {
            expectOnConnected(toSocket.pollEvent());
        }
        expectNoEvent(toSocket.pollEvent());
    }

    /**
     * The two event queues returned by {@link #exchangePackets(Socket, Socket)}, the Java
     * counterpart of the Rust {@code (VecDeque<SocketEvent>, VecDeque<SocketEvent>)} tuple.
     *
     * <p>The {@link #pollEventA()} and {@link #pollEventZ()} accessors mirror the Rust
     * {@code events_a.pop_front()}/{@code events_z.pop_front()} calls, returning an
     * {@link Optional} that can be fed straight into the {@link EventAssertions} helpers.
     *
     * @param eventsA the non-packet events collected from the first socket
     * @param eventsZ the non-packet events collected from the second socket
     */
    public record ExchangeResult(ArrayDeque<SocketEvent> eventsA, ArrayDeque<SocketEvent> eventsZ) {
        /**
         * Removes and returns the first collected event of the first socket
         * ({@code events_a.pop_front()}).
         *
         * @return the first pending event, or an empty optional if none remain
         */
        public Optional<SocketEvent> pollEventA() {
            return Optional.ofNullable(eventsA.pollFirst());
        }

        /**
         * Removes and returns the first collected event of the second socket
         * ({@code events_z.pop_front()}).
         *
         * @return the first pending event, or an empty optional if none remain
         */
        public Optional<SocketEvent> pollEventZ() {
            return Optional.ofNullable(eventsZ.pollFirst());
        }
    }
}
