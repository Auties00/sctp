package com.github.auties00.sctp.receive;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.association.Socket;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.IDataChunk;
import com.github.auties00.sctp.packet.chunk.SackChunk;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/// The a_rwnd a SACK advertises is the room left in the receiver's reassembly queue below its watermark (RFC 9260
/// section 6.2). The queue passes its watermark by the chunk that crosses it, and the room left must then be zero:
/// a negative room written as the unsigned 32-bit a_rwnd would announce a window of about 4 GiB.
@DisplayName("SACK a_rwnd of a receiver past its watermark")
class NegativeReceiveWindowAdvertisedAsHugeTest {
    private static final StreamId STREAM = new StreamId(1);
    private static final PayloadProtocolId PPID = new PayloadProtocolId(53);
    private static final int WINDOW = 20_000;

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

    private static boolean carriesData(byte[] packet, SctpOptions options) throws Exception {
        for (var chunk : SctpPacket.fromBytes(packet, options).chunks()) {
            if (chunk instanceof DataChunk || chunk instanceof IDataChunk) {
                return true;
            }
        }
        return false;
    }

    @Test
    @DisplayName("never advertises more than the receiver's window, even once its queue passed the watermark")
    void neverAdvertisesMoreThanTheWindow() throws Exception {
        var options = SctpOptions.builder()
                .rtoMin(Duration.ofSeconds(1))
                .rtoInitial(Duration.ofSeconds(1))
                .rtoMax(Duration.ofSeconds(1))
                .delayedAckMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO)
                .maxReceiverWindowBufferSize(WINDOW)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        // The first message is lost, so every later one of the ordered stream waits in Z's reassembly queue
        socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[100])), SendOptions.defaults());
        var lost = drainPackets(socketA);
        assertTrue(!lost.isEmpty() && carriesData(lost.getFirst(), options));

        var advertised = new ArrayList<Long>();
        for (var round = 0; round < 40; round++) {
            socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[700])), SendOptions.defaults());
            for (var packet : drainPackets(socketA)) {
                socketZ.handleInput(packet);
            }
            for (var packet : drainPackets(socketZ)) {
                for (var chunk : SctpPacket.fromBytes(packet, options).chunks()) {
                    if (chunk instanceof SackChunk sack) {
                        advertised.add(Integer.toUnsignedLong(sack.aRwnd()));
                    }
                }
                socketA.handleInput(packet);
            }
        }
        for (var window : advertised) {
            if (window > WINDOW) {
                fail("Z advertised an a_rwnd of " + window + " bytes, more than its " + WINDOW
                        + " byte window; every a_rwnd it sent: " + advertised);
            }
        }
    }
}
