package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// The receive-side message size limit: a receiver with `maxReceivedMessageSize` N delivers messages of up to N bytes
/// and aborts the association with a Protocol Violation when a sender that ignores the limit sends a larger one, in
/// one chunk or in many, ordered or unordered, with DATA or I-DATA. The two sockets run on a simulated clock.
@DisplayName("Received message size limit")
class ReceivedMessageSizeTest {
    private static final int LIMIT = 3_000;

    private record Outcome(List<Integer> delivered, List<SocketEvent> eventsA, List<SocketEvent> eventsZ) {
    }

    static Stream<Arguments> cases() {
        var cases = new ArrayList<Arguments>();
        for (var interleaving : new boolean[]{false, true}) {
            for (var unordered : new boolean[]{false, true}) {
                for (var size : new int[]{LIMIT - 1, LIMIT, LIMIT + 1, 4 * LIMIT, 100, 500}) {
                    cases.add(Arguments.of(interleaving, unordered, size));
                }
            }
        }
        return cases.stream();
    }

    @ParameterizedTest(name = "interleaving={0} unordered={1} size={2}")
    @MethodSource("cases")
    @DisplayName("delivers messages up to the limit and aborts on a larger one")
    void limit(boolean interleaving, boolean unordered, int size) throws SendException {
        // A limit below one chunk checks the single-chunk path: 100 bytes fit, 500 do not.
        var limit = size == 100 || size == 500 ? 200 : LIMIT;
        var a = createSocket("A", defaultOptions().toBuilder()
                .enableMessageInterleaving(interleaving)
                .build());
        var z = createSocket("Z", defaultOptions().toBuilder()
                .enableMessageInterleaving(interleaving)
                .maxReceivedMessageSize(limit)
                .build());
        connectSockets(a, z);
        a.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[size])),
                SendOptions.builder().unordered(unordered).build());
        a.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[10])),
                SendOptions.builder().unordered(unordered).build());
        var outcome = exchange(a, z);
        var aborted = outcome.eventsZ().stream()
                .anyMatch(event -> event instanceof SocketEvent.Aborted(var kind, var _)
                        && kind == ErrorKind.PROTOCOL_VIOLATION);
        if (size <= limit) {
            assertEquals(List.of(size, 10), outcome.delivered(), "events: " + outcome);
            assertFalse(aborted, "aborted: " + outcome);
        } else {
            assertTrue(outcome.delivered().stream().noneMatch(delivered -> delivered > limit),
                    "delivered an oversized message: " + outcome);
            assertTrue(aborted, "not aborted: " + outcome);
            assertTrue(outcome.eventsA().stream().anyMatch(SocketEvent.Aborted.class::isInstance),
                    "the sender saw no ABORT: " + outcome);
        }
    }

    private static Outcome exchange(Socket a, Socket z) {
        var delivered = new ArrayList<Integer>();
        var eventsA = new ArrayList<SocketEvent>();
        var eventsZ = new ArrayList<SocketEvent>();
        for (var iteration = 0; iteration < 100_000; iteration++) {
            var again = false;
            var eventA = a.pollEvent();
            if (eventA.isPresent()) {
                again = true;
                if (eventA.get() instanceof SocketEvent.SendPacket(var packet)) {
                    z.handleInput(packet);
                } else {
                    eventsA.add(eventA.get());
                }
            }
            var eventZ = z.pollEvent();
            if (eventZ.isPresent()) {
                again = true;
                if (eventZ.get() instanceof SocketEvent.SendPacket(var packet)) {
                    a.handleInput(packet);
                } else {
                    eventsZ.add(eventZ.get());
                }
            }
            for (var message = z.nextMessage(); message.isPresent(); message = z.nextMessage()) {
                delivered.add(message.get().payload().remaining());
            }
            if (!again) {
                if (delivered.size() == 2) {
                    break;
                }
                var timeoutA = a.pollTimeout();
                var timeoutZ = z.pollTimeout();
                var timeout = timeoutA.compareTo(timeoutZ) <= 0 ? timeoutA : timeoutZ;
                if (timeout.equals(SocketTime.infiniteFuture())) {
                    break;
                }
                a.advanceTime(timeout);
                z.advanceTime(timeout);
            }
        }
        return new Outcome(delivered, eventsA, eventsZ);
    }
}
