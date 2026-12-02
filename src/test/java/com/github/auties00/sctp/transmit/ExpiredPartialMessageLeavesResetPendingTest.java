package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.association.Socket;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// A stream reset requested while a message of the stream is part sent waits, paused, for that message to end. When
/// the message expires in the send queue instead, the queue drops it but leaves the stream pending rather than paused,
/// so the reset is never sent and never completes.
@DisplayName("Stream reset pending on an expired message")
class ExpiredPartialMessageLeavesResetPendingTest {
    private static final StreamId STREAM = new StreamId(1);
    private static final PayloadProtocolId PPID = new PayloadProtocolId(53);

    private static List<byte[]> drain(Socket socket, List<SocketEvent> others) {
        var packets = new ArrayList<byte[]>();
        while (true) {
            var event = socket.pollEvent();
            if (event.isEmpty()) {
                return packets;
            }
            if (event.get() instanceof SocketEvent.SendPacket(var packet)) {
                packets.add(packet);
            } else {
                others.add(event.get());
            }
        }
    }

    @Test
    @DisplayName("is performed once the part sent message expired")
    void resetPerformed() throws Exception {
        // A retransmission timeout past the lifetime, so no timer abandons the sent fragments
        var options = SctpOptions.builder()
                .rtoMin(Duration.ofSeconds(1))
                .rtoInitial(Duration.ofSeconds(1))
                .rtoMax(Duration.ofSeconds(1))
                .delayedAckMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        var eventsA = new ArrayList<SocketEvent>();
        var eventsZ = new ArrayList<SocketEvent>();
        socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[200_000])),
                SendOptions.builder().lifetime(Duration.ofMillis(100)).build());
        drain(socketA, eventsA).forEach(socketZ::handleInput);
        var sacks = drain(socketZ, eventsZ);
        // The message is part sent: the reset waits for it
        socketA.resetStreams(List.of(STREAM));
        var now = Duration.ofMillis(150).toNanos();
        socketA.advanceTime(new SocketTime(now));
        socketZ.advanceTime(new SocketTime(now));
        sacks.forEach(socketA::handleInput);
        // 20 simulated seconds of traffic and timers
        for (var step = 0; step < 200; step++) {
            var fromA = drain(socketA, eventsA);
            var fromZ = drain(socketZ, eventsZ);
            fromA.forEach(socketZ::handleInput);
            fromZ.forEach(socketA::handleInput);
            now += Duration.ofMillis(100).toNanos();
            socketA.advanceTime(new SocketTime(now));
            socketZ.advanceTime(new SocketTime(now));
        }
        assertTrue(eventsA.stream().anyMatch(event -> event instanceof SocketEvent.StreamsResetPerformed),
                "the reset was never performed: A raised " + eventsA + ", Z raised " + eventsZ);
    }
}
