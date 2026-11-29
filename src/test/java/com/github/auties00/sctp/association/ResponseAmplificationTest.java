package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.cause.UnrecognizedChunkErrorCause;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.chunk.ErrorChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatAckChunk;
import com.github.auties00.sctp.packet.chunk.HeartbeatRequestChunk;
import com.github.auties00.sctp.packet.chunk.InitChunk;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownAckChunk;
import com.github.auties00.sctp.packet.chunk.UnknownChunk;
import com.github.auties00.sctp.packet.parameter.HeartbeatInfoParameter;
import com.github.auties00.sctp.packet.parameter.IncomingSsnResetRequestParameter;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Random;
import java.util.stream.Stream;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Randomized checks that one received packet costs the receiver a bounded number of reply
 * packets, each within the MTU, however many chunks asking for a reply it carries: answering each
 * chunk with its own packet turned one 16 KB packet of 4-byte HEARTBEATs or unknown chunks into
 * 4,093 outbound packets, each sealed and sent on its own by the transport below.
 */
class ResponseAmplificationTest {
    /**
     * The largest packet Parley hands to the socket: one DTLS record of plaintext.
     */
    private static final int MAX_INBOUND = 16_384;

    /**
     * The chunk kinds a hostile peer can repeat in one packet, each asking for a reply.
     */
    enum Kind {
        EMPTY_HEARTBEAT, HEARTBEAT, UNKNOWN_REPORTED, EMPTY_DATA, SHUTDOWN_ACK, RECONFIG, INIT
    }

    static Stream<Arguments> floods() {
        var arguments = new ArrayList<Arguments>();
        for (var count : new int[]{1, 297, 4093}) {
            for (var seed = 0L; seed < 3; seed++) {
                for (var kind : Kind.values()) {
                    arguments.add(Arguments.of(EnumSet.of(kind), count, seed));
                }
                arguments.add(Arguments.of(EnumSet.allOf(Kind.class), count, seed));
                arguments.add(Arguments.of(EnumSet.of(Kind.EMPTY_HEARTBEAT, Kind.UNKNOWN_REPORTED), count, seed));
            }
        }
        return arguments.stream();
    }

    @ParameterizedTest(name = "{0} x {1}, seed {2}")
    @MethodSource("floods")
    void onePacketGetsBoundedReplies(EnumSet<Kind> kinds, int count, long seed) throws Exception {
        var random = new Random(seed);
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        while (socketA.pollEvent().isPresent()) {
        }

        var builder = SctpPacket.builder(
                socketA.verificationTag(), options.localPort(), options.remotePort(), MAX_INBOUND);
        var pool = kinds.toArray(Kind[]::new);
        var present = EnumSet.noneOf(Kind.class);
        for (var i = 0; i < count; i++) {
            var kind = pool[random.nextInt(pool.length)];
            var chunk = chunkOf(kind, random);
            if (SctpMath.roundUpTo4(chunk.serializedSize()) > builder.bytesRemaining()) {
                break;
            }
            builder.add(chunk);
            present.add(kind);
        }
        var inbound = builder.build();

        socketA.handleInput(inbound);

        var packets = 0;
        var bytes = 0L;
        for (var event = socketA.pollEvent(); event.isPresent(); event = socketA.pollEvent()) {
            if (event.get() instanceof SocketEvent.SendPacket(var packet)) {
                packets++;
                bytes += packet.length;
                assertTrue(packet.length <= options.mtu(),
                        "reply of " + packet.length + " bytes exceeds the MTU " + options.mtu());
                SctpPacket.fromBytes(packet, options);
            }
        }
        // One reply of each kind present, plus a SACK or a flush of the send queue
        var repliesAsked = present.size() - (present.contains(Kind.EMPTY_HEARTBEAT) ? 1 : 0);
        assertTrue(packets <= repliesAsked + 1,
                packets + " reply packets to one packet of " + present + " (" + inbound.length + " bytes)");
        assertTrue(bytes <= inbound.length + (long) repliesAsked * 256,
                bytes + " reply bytes to a packet of " + inbound.length + " bytes");
        assertEquals(SocketState.CONNECTED, socketA.state());
    }

    @Test
    void heartbeatWithoutInfoIsNotAnswered() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        while (socketA.pollEvent().isPresent()) {
        }

        for (var parameters : List.of(
                List.<com.github.auties00.sctp.packet.parameter.Parameter>of(),
                List.<com.github.auties00.sctp.packet.parameter.Parameter>of(
                        new HeartbeatInfoParameter(new byte[]{1}), new HeartbeatInfoParameter(new byte[]{2})))) {
            socketA.handleInput(SctpPacket.builder(
                            socketA.verificationTag(), options.localPort(), options.remotePort(), options.mtu())
                    .add(new HeartbeatRequestChunk(parameters))
                    .build());
            var violations = 0;
            for (var event = socketA.pollEvent(); event.isPresent(); event = socketA.pollEvent()) {
                switch (event.get()) {
                    case SocketEvent.SendPacket _ -> throw new AssertionError("HEARTBEAT with "
                            + parameters.size() + " info parameters was answered");
                    case SocketEvent.Error(var kind, _) when kind == ErrorKind.PROTOCOL_VIOLATION -> violations++;
                    default -> {
                    }
                }
            }
            assertEquals(1, violations);
        }
        assertEquals(SocketState.CONNECTED, socketA.state());
    }

    @Test
    void heartbeatTooLargeToEchoIsNotAnswered() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        while (socketA.pollEvent().isPresent()) {
        }

        socketA.handleInput(SctpPacket.builder(
                        socketA.verificationTag(), options.localPort(), options.remotePort(), MAX_INBOUND)
                .add(new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(new byte[4000]))))
                .build());
        for (var event = socketA.pollEvent(); event.isPresent(); event = socketA.pollEvent()) {
            assertTrue(!(event.get() instanceof SocketEvent.SendPacket), "oversized HEARTBEAT was echoed");
        }

        // One that fits is still echoed whole
        var info = new byte[1000];
        new Random(1).nextBytes(info);
        socketA.handleInput(SctpPacket.builder(
                        socketA.verificationTag(), options.localPort(), options.remotePort(), MAX_INBOUND)
                .add(new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(info.clone()))))
                .build());
        var reply = firstSentPacket(socketA, options);
        var ack = assertInstanceOf(HeartbeatAckChunk.class, reply.chunks().getFirst());
        assertArrayEquals(info, assertInstanceOf(HeartbeatInfoParameter.class, ack.parameters().getFirst()).info());
    }

    @Test
    void largeUnknownChunkIsReportedTruncatedToTheMtu() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);
        while (socketA.pollEvent().isPresent()) {
        }

        var value = new byte[MAX_INBOUND - 12 - 4];
        new Random(2).nextBytes(value);
        var unknown = new UnknownChunk(0xC9, 0x5A, value);
        socketA.handleInput(SctpPacket.builder(
                        socketA.verificationTag(), options.localPort(), options.remotePort(), MAX_INBOUND)
                .add(unknown)
                .build());

        byte[] sent = null;
        for (var event = socketA.pollEvent(); event.isPresent(); event = socketA.pollEvent()) {
            if (event.get() instanceof SocketEvent.SendPacket(var packet)) {
                assertTrue(sent == null, "more than one reply");
                sent = packet;
            }
        }
        assertTrue(sent != null && sent.length <= options.mtu(), "no reply within the MTU");
        var error = assertInstanceOf(ErrorChunk.class, SctpPacket.fromBytes(sent, options).chunks().getFirst());
        var cause = assertInstanceOf(UnrecognizedChunkErrorCause.class, error.errorCauses().getFirst());
        var whole = new byte[unknown.serializedSize()];
        unknown.serializeTo(whole, 0);
        assertTrue(cause.chunk().length > 4);
        assertArrayEquals(Arrays.copyOf(whole, cause.chunk().length), cause.chunk());
        assertEquals(SocketState.CONNECTED, socketA.state());
    }

    private static SctpPacket firstSentPacket(Socket socket, SctpOptions options) throws Exception {
        for (var event = socket.pollEvent(); event.isPresent(); event = socket.pollEvent()) {
            if (event.get() instanceof SocketEvent.SendPacket(var packet)) {
                return SctpPacket.fromBytes(packet, options);
            }
        }
        throw new AssertionError("no packet sent");
    }

    private static Chunk chunkOf(Kind kind, Random random) {
        return switch (kind) {
            case EMPTY_HEARTBEAT -> new HeartbeatRequestChunk(List.of());
            case HEARTBEAT -> {
                var info = new byte[1 + random.nextInt(16)];
                random.nextBytes(info);
                yield new HeartbeatRequestChunk(List.of(new HeartbeatInfoParameter(info)));
            }
            case UNKNOWN_REPORTED -> {
                // 0xC0 is FORWARD-TSN and 0xC2 I-FORWARD-TSN; every other 0xC0-0xFF type is unknown
                int type;
                do {
                    type = 0xC0 | random.nextInt(0x40);
                } while (type == 0xC0 || type == 0xC2);
                var value = new byte[random.nextInt(9)];
                random.nextBytes(value);
                yield new UnknownChunk(type, random.nextInt(256), value);
            }
            // A DATA chunk (type 0, flags B and E) of 12 header bytes and no user data
            case EMPTY_DATA -> {
                var value = new byte[12];
                random.nextBytes(value);
                yield new UnknownChunk(0, 0x03, value);
            }
            case SHUTDOWN_ACK -> new ShutdownAckChunk();
            case RECONFIG -> new ReConfigChunk(List.of(
                    new IncomingSsnResetRequestParameter(random.nextInt(), List.of())));
            case INIT -> new InitChunk(
                    1 + random.nextInt(Integer.MAX_VALUE - 1), 65_536, 16, 16,
                    new TransmissionSequenceNumber(random.nextInt()), List.of());
        };
    }
}
