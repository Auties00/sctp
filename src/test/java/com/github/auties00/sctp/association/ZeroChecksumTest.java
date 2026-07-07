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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.SctpPacket;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.EventAssertions.expectOnConnected;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

/**
 * Integration tests for zero-checksum support (RFC 9653): the negotiated capability and which
 * packets of the handshake and data transfer are sent with a zero vs. computed checksum. Ported
 * from {@code socket/socket_tests.rs}.
 */
class ZeroChecksumTest {
    @Test
    void zeroChecksumCapabilityIsSet() {
        for (var flags : new boolean[][]{{false, false}, {false, true}, {true, false}, {true, true}}) {
            var aEnable = flags[0];
            var zEnable = flags[1];
            var optionsA = defaultOptions().toBuilder()
                    .zeroChecksumMethod(aEnable
                            ? ZeroChecksumMethod.LOWER_LAYER_DTLS
                            : ZeroChecksumMethod.NONE)
                    .build();
            var optionsZ = defaultOptions().toBuilder()
                    .zeroChecksumMethod(zEnable
                            ? ZeroChecksumMethod.LOWER_LAYER_DTLS
                            : ZeroChecksumMethod.NONE)
                    .build();

            var socketA = createSocket("A", optionsA);
            var socketZ = createSocket("Z", optionsZ);
            connectSockets(socketA, socketZ);

            var capabilitiesA = socketA.capabilities().orElseThrow();
            assertEquals(aEnable && zEnable, capabilitiesA.zeroChecksum());

            var capabilitiesZ = socketZ.capabilities().orElseThrow();
            assertEquals(aEnable && zEnable, capabilitiesZ.zeroChecksum());
        }
    }

    @Test
    void alwaysSendsInitWithNonZeroChecksum() throws PacketParseException {
        var options = defaultOptions().toBuilder()
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        var socketA = createSocket("A", options);
        socketA.connect();
        // A -> INIT -> Z
        var packet = expectSentPacket(socketA.pollEvent());
        var parsed = SctpPacket.fromBytes(packet, options);
        assertNotEquals(0, parsed.commonHeader().checksum());
    }

    @Test
    void maySendInitAckWithZeroChecksum() throws PacketParseException {
        var options = defaultOptions().toBuilder()
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));

        // A <- INIT_ACK <- Z
        var packet = expectSentPacket(socketZ.pollEvent());
        var parsed = SctpPacket.fromBytes(packet, options);
        assertEquals(0, parsed.commonHeader().checksum());
    }

    @Test
    void alwaysSendsCookieEchoWithNonZeroChecksum() throws PacketParseException {
        var options = defaultOptions().toBuilder()
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // A -> COOKIE_ECHO -> Z
        var packet = expectSentPacket(socketA.pollEvent());
        var parsed = SctpPacket.fromBytes(packet, options);
        assertNotEquals(0, parsed.commonHeader().checksum());
    }

    @Test
    void sendsCookieAckWithZeroChecksum() throws PacketParseException {
        var options = defaultOptions().toBuilder()
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> COOKIE_ECHO -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectOnConnected(socketZ.pollEvent());

        // A <- COOOKIE_ACK <- Z
        var packet = expectSentPacket(socketZ.pollEvent());
        var parsed = SctpPacket.fromBytes(packet, options);
        assertEquals(0, parsed.commonHeader().checksum());
    }

    @Test
    void sendsDataWithZeroChecksum() throws SendException, PacketParseException {
        var options = defaultOptions().toBuilder()
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());

        var packet = expectSentPacket(socketA.pollEvent());
        var parsed = SctpPacket.fromBytes(packet, options);
        assertEquals(0, parsed.commonHeader().checksum());
    }

    @Test
    void allPacketsAfterConnectHaveZeroChecksum() throws SendException, PacketParseException {
        var options = defaultOptions().toBuilder()
                .zeroChecksumMethod(ZeroChecksumMethod.LOWER_LAYER_DTLS)
                .build();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() * 10])),
                SendOptions.defaults());
        socketZ.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[options.mtu() * 10])),
                SendOptions.defaults());

        while (true) {
            var eventA = socketA.pollEvent();
            if (eventA.isPresent()) {
                if (eventA.get() instanceof SocketEvent.SendPacket(var send)) {
                    var packet = SctpPacket.fromBytes(send, options);
                    assertEquals(0, packet.commonHeader().checksum());
                    socketZ.handleInput(send);
                }
                continue;
            }
            var eventZ = socketZ.pollEvent();
            if (eventZ.isPresent()) {
                if (eventZ.get() instanceof SocketEvent.SendPacket(var send)) {
                    var packet = SctpPacket.fromBytes(send, options);
                    assertEquals(0, packet.commonHeader().checksum());
                    socketA.handleInput(send);
                }
                continue;
            }
            break;
        }
    }
}
