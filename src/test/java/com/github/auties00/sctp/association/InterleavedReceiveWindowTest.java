package com.github.auties00.sctp.association;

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
import java.util.Random;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// Many large messages enqueued at once on different streams of an association that negotiated message interleaving
/// (RFC 8260): their fragments are produced in turn, and once the partially sent messages together outgrow the
/// receiver's reassembly buffer none of them can complete. The sender must keep the started messages within the
/// window the receiver announced, so every message is delivered and the association stays up, with interleaving on
/// as with it off. Both sockets run on a simulated clock through a bounded exchange loop that can drop packets.
@DisplayName("Interleaved messages within the receiver window")
class InterleavedReceiveWindowTest {
    private static final int WINDOW = 64 * 1024;

    private static SctpOptions options(boolean interleaving) {
        return defaultOptions().toBuilder()
                .maxReceiverWindowBufferSize(WINDOW)
                .enableMessageInterleaving(interleaving)
                .build();
    }

    /// The outcome of an exchange: the messages delivered to Z and every non-packet event of either side.
    private record Outcome(int delivered, List<SocketEvent> events) {
        boolean aborted() {
            return events.stream().anyMatch(SocketEvent.Aborted.class::isInstance);
        }
    }

    /// Exchanges packets, dropping each with probability `lossPercent` from `random`, until `expected` messages
    /// reached Z, an association aborted, or `maxIterations` passed; Z's reader takes every assembled message.
    private static Outcome exchange(Socket a, Socket z, Random random, int lossPercent, int expected, int maxIterations) {
        var delivered = 0;
        var events = new ArrayList<SocketEvent>();
        for (var iteration = 0; iteration < maxIterations; iteration++) {
            var again = false;
            for (var fromA : new boolean[]{true, false}) {
                var from = fromA ? a : z;
                var to = fromA ? z : a;
                var event = from.pollEvent();
                if (event.isPresent()) {
                    again = true;
                    if (event.get() instanceof SocketEvent.SendPacket(var packet)) {
                        if (random.nextInt(100) >= lossPercent) {
                            to.handleInput(packet);
                        }
                    } else {
                        events.add(event.get());
                    }
                }
            }
            while (z.nextMessage().isPresent()) {
                delivered++;
            }
            if (delivered >= expected || events.stream().anyMatch(SocketEvent.Aborted.class::isInstance)) {
                break;
            }
            if (!again) {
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
        return new Outcome(delivered, events);
    }

    /// Every message count from 1 to 64 for each size, the sizes small, near a quarter and near half of the window.
    static Stream<Arguments> fanOut() {
        return IntStream.of(4 * 1024, 16 * 1024, 30 * 1024).boxed()
                .flatMap(size -> IntStream.rangeClosed(1, 64)
                        .filter(count -> count <= 8 || count % 4 == 0)
                        .boxed()
                        .flatMap(count -> Stream.of(true, false).map(interleaving -> Arguments.of(count, size, interleaving))));
    }

    @ParameterizedTest(name = "{0} x {1} bytes, interleaving {2}")
    @MethodSource("fanOut")
    @DisplayName("delivers one message on each of many streams sent at once")
    void fanOutDelivers(int count, int size, boolean interleaving) throws SendException {
        var a = createSocket("A", options(interleaving));
        var z = createSocket("Z", options(interleaving));
        connectSockets(a, z);
        for (var index = 0; index < count; index++) {
            a.send(new Message(new StreamId(1 + index), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[size])),
                    SendOptions.defaults());
        }
        var outcome = exchange(a, z, new Random(count), 0, count, 5_000_000);
        assertTrue(!outcome.aborted(), "the association was aborted: " + outcome.events());
        assertEquals(count, outcome.delivered(), "events: " + outcome.events());
    }

    @ParameterizedTest(name = "seed {0}")
    @MethodSource("seeds")
    @DisplayName("delivers many interleaved messages near half the window over a lossy path")
    void lossyFanOut(int seed) throws SendException {
        var a = createSocket("A", options(true));
        var z = createSocket("Z", options(true));
        connectSockets(a, z);
        var count = 24;
        for (var index = 0; index < count; index++) {
            a.send(new Message(new StreamId(1 + index), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[30 * 1024])),
                    SendOptions.defaults());
        }
        var outcome = exchange(a, z, new Random(seed), 5, count, 10_000_000);
        assertTrue(!outcome.aborted(), "the association was aborted: " + outcome.events());
        assertEquals(count, outcome.delivered(), "events: " + outcome.events());
    }

    static IntStream seeds() {
        return IntStream.range(0, 8);
    }
}
