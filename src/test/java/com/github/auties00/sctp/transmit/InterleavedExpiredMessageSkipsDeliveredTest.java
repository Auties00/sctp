package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.association.Socket;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.function.Predicate;

import static org.junit.jupiter.api.Assertions.assertTrue;

/// With message interleaving (RFC 8260), a timed message that expires after its first fragments were sent is
/// abandoned with a placeholder end fragment that takes the next TSN: the messages of the same ordered stream
/// produced meanwhile get earlier TSNs. When the next message on the stream is abandoned too before the placeholder is
/// skipped, one I-FORWARD-TSN covers both and names the larger MID, so the receiver also skips the message between
/// them, which it received whole (stranded behind the unfinished one) and the sender reports as delivered.
///
/// RFC 3758 section 3.5 and RFC 8260 section 2.3 skip only abandoned messages; the message between them was never
/// abandoned.
@DisplayName("I-FORWARD-TSN after an interleaved message expires part sent")
class InterleavedExpiredMessageSkipsDeliveredTest {
    private static final StreamId STREAM = StreamId.of(1);
    private static final PayloadProtocolId PPID = PayloadProtocolId.of(53);

    @Test
    @DisplayName("delivers the message received between two messages that expired part sent")
    void deliveredMessageNotSkipped() throws Exception {
        var options = SctpOptions.builder()
                .enableMessageInterleaving(true)
                .heartbeatInterval(Duration.ZERO)
                .build();
        var a = new Socket("A", options, new Random(1));
        var z = new Socket("Z", options, new Random(2));
        var clock = new long[]{0};
        var lifecycle = new ArrayList<SocketEvent.Lifecycle>();
        var received = new ArrayList<Byte>();
        // Every packet from A carrying a fragment of the third message (filled with 0x22) is lost
        Predicate<byte[]> lost = packet -> carriesFragmentStartingWith(packet, options, (byte) 0x22);

        a.connect();
        exchange(a, z, clock, 0, lost, lifecycle, received, false);

        // The first message is larger than the initial congestion window: its first fragments go out, then A gets no
        // acknowledgement until the message expired with fragments left to send
        var lifetime = Duration.ofMillis(100);
        a.send(new Message(STREAM, PPID, filled(40_000, (byte) 0x00)), timed(lifetime, 1));
        exchange(a, z, clock, 0, lost, lifecycle, received, true);
        advance(a, z, clock, 150);

        // The second message is small and arrives whole; the third, as large as the first, loses every fragment
        a.send(new Message(STREAM, PPID, filled(100, (byte) 0x11)), timed(Duration.ofSeconds(30), 2));
        a.send(new Message(STREAM, PPID, filled(40_000, (byte) 0x22)), timed(lifetime, 3));
        exchange(a, z, clock, 3_000, lost, lifecycle, received, false);

        var secondDelivered = lifecycle.stream().anyMatch(event -> event instanceof SocketEvent.Lifecycle.Delivered
                && event.id().value() == 2);
        assertTrue(secondDelivered, "precondition: the sender reports the second message delivered: " + lifecycle);
        assertTrue(received.contains((byte) 0x11), "the receiver skipped the second message, which it received whole "
                + "and the sender reports delivered; it delivered " + received);
    }

    private static SendOptions timed(Duration lifetime, long id) {
        return SendOptions.builder().lifetime(lifetime).lifecycleId(LifecycleId.of(id)).build();
    }

    private static ByteBuffer filled(int size, byte value) {
        var bytes = new byte[size];
        Arrays.fill(bytes, value);
        return ByteBuffer.wrap(bytes);
    }

    /// Moves both clocks forward by `millis` without exchanging packets.
    private static void advance(Socket a, Socket z, long[] clock, long millis) {
        clock[0] += millis;
        var now = SocketTime.zero().plus(Duration.ofMillis(clock[0]));
        a.advanceTime(now);
        z.advanceTime(now);
    }

    /// Exchanges packets, firing timers in time order for `millis`; with `holdAcknowledgements`, the packets Z sends
    /// are lost, so A gets no acknowledgement.
    private static void exchange(Socket a, Socket z, long[] clock, long millis, Predicate<byte[]> lostFromA,
                                 List<SocketEvent.Lifecycle> lifecycle, List<Byte> received,
                                 boolean holdAcknowledgements) {
        var end = clock[0] + millis;
        while (true) {
            var moved = true;
            while (moved) {
                moved = false;
                var fromA = new ArrayDeque<byte[]>();
                for (var event = a.pollEvent(); event.isPresent(); event = a.pollEvent()) {
                    moved = true;
                    switch (event.get()) {
                        case SocketEvent.SendPacket(var packet) -> fromA.add(packet);
                        case SocketEvent.Lifecycle life -> lifecycle.add(life);
                        default -> {
                        }
                    }
                }
                for (var packet : fromA) {
                    if (!lostFromA.test(packet)) {
                        z.handleInput(packet);
                    }
                }
                for (var event = z.pollEvent(); event.isPresent(); event = z.pollEvent()) {
                    moved = true;
                    if (event.get() instanceof SocketEvent.SendPacket(var packet) && !holdAcknowledgements) {
                        a.handleInput(packet);
                    }
                }
                for (var message = z.pollMessage(); message != null; message = z.pollMessage()) {
                    moved = true;
                    received.add(message.payload().get(message.payload().position()));
                }
            }
            var next = Math.min(a.pollTimeout().nanos(), z.pollTimeout().nanos());
            var nextMillis = next == Long.MAX_VALUE ? Long.MAX_VALUE : (next + 999_999) / 1_000_000;
            if (nextMillis > end) {
                if (clock[0] < end) {
                    advance(a, z, clock, end - clock[0]);
                }
                return;
            }
            advance(a, z, clock, Math.max(0, nextMillis - clock[0]));
        }
    }

    /// {@return whether a packet carries an I-DATA fragment whose payload starts with `first`}
    private static boolean carriesFragmentStartingWith(byte[] packet, SctpOptions options, byte first) {
        try {
            for (var chunk : SctpPacket.fromBytes(packet.clone(), options, false).chunks()) {
                if (chunk instanceof IDataChunk(var _, var data, var _)) {
                    var payload = data.payloadBuffer();
                    if (payload.hasRemaining() && payload.get(payload.position()) == first) {
                        return true;
                    }
                }
            }
            return false;
        } catch (Exception exception) {
            return false;
        }
    }
}
