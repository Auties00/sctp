package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.packet.cause.OutOfResourceErrorCause;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// The receiver's admission of DATA above the reassembly queue's watermark: a chunk that fills the first gap is taken
/// so the messages behind it can complete, a receiver whose reader lags closes its window without failing, and a
/// queue full of fragments that can never be delivered aborts the association with an Out of Resource cause. The
/// two sockets run on a simulated clock through a bounded exchange loop that can drop the packets either one sends.
@DisplayName("Receive window above the reassembly watermark")
class ReceiveWatermarkTest {
    private static final int WINDOW = 64 * 1024;

    /// Decides whether to lose a packet, from which side sent it and its index among that side's packets.
    private interface Drop {
        boolean drop(boolean fromZ, int index);
    }

    /// The outcome of an exchange: messages delivered to Z, and the non-packet events of each side.
    private record Outcome(int delivered, List<SocketEvent> eventsA, List<SocketEvent> eventsZ) {
        boolean aborted(ErrorKind kind) {
            return eventsZ.stream().anyMatch(event -> event instanceof SocketEvent.Aborted(var k, var _) && k == kind)
                    || eventsA.stream().anyMatch(event -> event instanceof SocketEvent.Aborted(var k, var _) && k == kind);
        }

        boolean aborted() {
            return eventsZ.stream().anyMatch(SocketEvent.Aborted.class::isInstance)
                    || eventsA.stream().anyMatch(SocketEvent.Aborted.class::isInstance);
        }
    }

    private static SctpOptions options() {
        return defaultOptions().toBuilder().maxReceiverWindowBufferSize(WINDOW).build();
    }

    /// Exchanges packets until `expected` messages reached Z, both sides are idle, or `maxIterations` passed; Z's
    /// reader takes the assembled messages only when `read`.
    private static Outcome exchange(Socket a, Socket z, Drop drop, boolean read, int expected, int maxIterations) {
        var delivered = 0;
        var indexA = 0;
        var indexZ = 0;
        var eventsA = new ArrayList<SocketEvent>();
        var eventsZ = new ArrayList<SocketEvent>();
        for (var iteration = 0; iteration < maxIterations; iteration++) {
            var again = false;
            var eventA = a.pollEvent();
            if (eventA.isPresent()) {
                again = true;
                if (eventA.get() instanceof SocketEvent.SendPacket(var packet)) {
                    if (!drop.drop(false, indexA++)) {
                        z.handleInput(packet);
                    }
                } else {
                    eventsA.add(eventA.get());
                }
            }
            var eventZ = z.pollEvent();
            if (eventZ.isPresent()) {
                again = true;
                if (eventZ.get() instanceof SocketEvent.SendPacket(var packet)) {
                    if (!drop.drop(true, indexZ++)) {
                        a.handleInput(packet);
                    }
                } else {
                    eventsZ.add(eventZ.get());
                }
            }
            if (read) {
                while (z.nextMessage().isPresent()) {
                    delivered++;
                }
            }
            if (delivered >= expected) {
                break;
            }
            if (!again) {
                if (!read) {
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

    private static void send(Socket socket, int streamId, int size) throws SendException {
        socket.send(new Message(new StreamId(streamId), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[size])),
                SendOptions.defaults());
    }

    @Test
    @DisplayName("delivers a message larger than the watermark but within the window")
    void messageAboveWatermark() throws SendException {
        var a = createSocket("A", options());
        var z = createSocket("Z", options());
        connectSockets(a, z);
        send(a, 1, 60 * 1024);
        var outcome = exchange(a, z, (_, _) -> false, true, 1, 200_000);
        assertEquals(1, outcome.delivered(), "events: " + outcome);
        assertTrue(!outcome.aborted(), "the association was aborted: " + outcome);
    }

    @Test
    @DisplayName("takes the retransmission that fills the gap of a message held above the watermark")
    void gapFillAboveWatermark() throws SendException {
        var a = createSocket("A", options());
        var z = createSocket("Z", options());
        connectSockets(a, z);
        send(a, 1, 60 * 1024);
        var outcome = exchange(a, z, (fromZ, index) -> !fromZ && index == 0, true, 1, 200_000);
        assertEquals(1, outcome.delivered(), "events: " + outcome);
        assertTrue(!outcome.aborted(), "the association was aborted: " + outcome);
    }

    @ParameterizedTest(name = "seed {0}")
    @ValueSource(ints = {0, 1, 2, 3, 4, 5, 6, 7})
    @DisplayName("delivers bulk messages near the window size over a lossy path")
    void lossyBulk(int seed) throws SendException {
        var a = createSocket("A", options());
        var z = createSocket("Z", options());
        connectSockets(a, z);
        var count = 10;
        for (var index = 0; index < count; index++) {
            send(a, 1 + index % 2, 50 * 1024);
        }
        var random = new Random(seed);
        var outcome = exchange(a, z, (_, _) -> random.nextInt(100) < 10, true, count, 2_000_000);
        assertEquals(count, outcome.delivered(), "events: " + outcome);
    }

    @Test
    @DisplayName("closes the window while the reader lags, without failing, and delivers everything once it reads")
    void laggingReader() throws SendException {
        var a = createSocket("A", options());
        var z = createSocket("Z", options());
        connectSockets(a, z);
        var count = 100;
        for (var index = 0; index < count; index++) {
            send(a, 1, 1024);
        }
        var unread = exchange(a, z, (_, _) -> false, false, count, 200_000);
        assertTrue(!unread.aborted(), "the association was aborted: " + unread);
        var ready = z.messagesReadyCount();
        assertTrue(ready < count, "the window never closed: " + ready);
        assertTrue(ready * 1024 >= WINDOW * 8 / 10, "the window closed early: " + ready);
        var outcome = exchange(a, z, (_, _) -> false, true, count, 200_000);
        assertEquals(count, outcome.delivered(), "events: " + outcome);
        assertTrue(!outcome.aborted(), "the association was aborted: " + outcome);
    }

    @Test
    @DisplayName("aborts with Out of Resource when a message can never fit the reassembly queue")
    void exhaustedQueueAborts() throws SendException {
        var a = createSocket("A", options());
        var z = createSocket("Z", options());
        connectSockets(a, z);
        send(a, 1, 2 * WINDOW);
        var outcome = exchange(a, z, (_, _) -> false, true, 1, 200_000);
        assertEquals(0, outcome.delivered());
        assertTrue(outcome.eventsZ().stream().anyMatch(event ->
                        event instanceof SocketEvent.Aborted(var kind, var _) && kind == ErrorKind.RESOURCE_EXHAUSTION),
                "the receiver did not abort for resource exhaustion: " + outcome);
        assertEquals(List.of(OutOfResourceErrorCause.TYPE), a.abortCauseCodes(),
                "the sender did not learn of the Out of Resource cause: " + outcome);
    }
}
