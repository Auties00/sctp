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
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/// A plain (not streaming) ordered message whose lifetime runs out after some of its fragments were sent and acked
/// must be abandoned with a FORWARD-TSN when the send queue drops its unsent rest: otherwise the receiver keeps its
/// first fragments and waits for the rest forever, holding every later message of the stream.
@DisplayName("Expired partially sent message")
class ExpiredPartiallySentMessageBlocksOrderedStreamTest {
    private static final StreamId STREAM = new StreamId(1);
    private static final PayloadProtocolId PPID = new PayloadProtocolId(53);

    private static List<byte[]> drainPackets(Socket socket) {
        var packets = new ArrayList<byte[]>();
        while (true) {
            var event = socket.pollEvent();
            if (event.isEmpty()) {
                return packets;
            }
            if (event.get() instanceof SocketEvent.SendPacket(var packet)) {
                packets.add(packet);
            }
        }
    }

    @Test
    @DisplayName("is skipped by the receiver, which then delivers the next message of the ordered stream")
    void nextMessageDelivered() throws Exception {
        // A retransmission timeout well past the lifetime, as on any real path, so no timer abandons the fragments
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

        // Far more than the first congestion window: only its first fragments leave before the lifetime ends
        socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[200_000])),
                SendOptions.builder().lifetime(Duration.ofMillis(100)).build());
        var burst = drainPackets(socketA);
        assertTrue(!burst.isEmpty());
        burst.forEach(socketZ::handleInput);
        var sacks = drainPackets(socketZ);

        // The lifetime runs out before the SACKs reach the sender, which acks every sent fragment and then meets the
        // expired rest of the message in its send queue
        var later = new SocketTime(Duration.ofMillis(150).toNanos());
        socketA.advanceTime(later);
        socketZ.advanceTime(later);
        sacks.forEach(socketA::handleInput);
        exchangePackets(socketA, socketZ);
        assertEquals(0, socketZ.messagesReadyCount(), "the expired message must not be delivered");

        socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[]{1, 2, 3})), SendOptions.defaults());
        exchangePackets(socketA, socketZ);

        assertEquals(1, socketZ.messagesReadyCount(),
                "the receiver still waits for the end of the expired message, holding the next one");
        assertEquals(3, toArray(socketZ.nextMessage().orElseThrow().payload()).length);
    }
}
