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

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.packet.PacketParseException;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.chunk.AbortChunk;
import com.github.auties00.sctp.packet.chunk.CookieEchoChunk;
import com.github.auties00.sctp.packet.chunk.DataChunk;
import com.github.auties00.sctp.packet.chunk.InitAckChunk;
import com.github.auties00.sctp.packet.chunk.InitChunk;
import com.github.auties00.sctp.packet.cause.MissingMandatoryParameterErrorCause;
import com.github.auties00.sctp.packet.parameter.StateCookieParameter;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;

import static com.github.auties00.sctp.support.EventAssertions.expectNoEvent;
import static com.github.auties00.sctp.support.EventAssertions.expectOnAborted;
import static com.github.auties00.sctp.support.EventAssertions.expectOnConnected;
import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Two-peer integration tests for connection establishment: the four-way INIT / INIT_ACK /
 * COOKIE_ECHO / COOKIE_ACK handshake, its collision, loss, retry and abort paths, and INIT/INIT_ACK
 * retransmission parameters. Ported from {@code socket/socket_tests.rs}.
 */
class ConnectionEstablishmentTest {
    @Test
    void establishConnection() {
        var options = defaultOptions();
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
        // A <- COOKIE_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnConnected(socketA.pollEvent());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());
    }

    @Test
    void establishConnectionWithSetupCollision() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();
        socketZ.connect();

        exchangePackets(socketA, socketZ);

        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());
    }

    @Test
    void establishSimultaneousConnection() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.connect();
        // INIT isn't received by Z, as it wasn't ready yet.
        assertInstanceOf(SocketEvent.SendPacket.class, socketA.pollEvent().orElseThrow());

        socketZ.connect();

        // A <- INIT <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> INIT_ACK -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- COOKIE_ECHO <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnConnected(socketA.pollEvent());
        assertEquals(SocketState.CONNECTED, socketA.state());

        // A -> COOKIE_ACK -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectOnConnected(socketZ.pollEvent());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void attemptConnectWithoutCookie() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        var packet = expectSentPacket(socketZ.pollEvent());
        var chunks = SctpPacket.fromBytes(packet, options).chunks();
        if (!(chunks.get(chunks.size() - 1) instanceof InitAckChunk initAck)) { // .pop().unwrap()
            throw new IllegalStateException(); // unreachable!()
        }

        // Create a new INIT_ACK and filter out the state cookie.
        var parameters = initAck.parameters().stream()
                .filter(p -> !(p instanceof StateCookieParameter))
                .toList();
        var rebuiltPacket = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                options.mtu())
                .add(new InitAckChunk(
                        initAck.initiateTag(),
                        initAck.aRwnd(),
                        initAck.nbrOutboundStreams(),
                        initAck.nbrInboundStreams(),
                        initAck.initialTsn(),
                        parameters))
                .build();
        socketA.handleInput(rebuiltPacket);

        var abortPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), options);
        var abort = assertInstanceOf(AbortChunk.class, abortPacket.chunks().get(0));
        assertEquals(1, abort.errorCauses().size());
        var cause = assertInstanceOf(MissingMandatoryParameterErrorCause.class,
                abort.errorCauses().get(0));
        assertEquals(List.of(StateCookieParameter.TYPE), cause.missingParameters());
        assertEquals(ErrorKind.PROTOCOL_VIOLATION, expectOnAborted(socketA.pollEvent()));
    }

    @Test
    void attemptConnectWithCookieTooLargeToEcho() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        socketA.connect();
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        var packet = expectSentPacket(socketZ.pollEvent());
        var chunks = SctpPacket.fromBytes(packet, options).chunks();
        if (!(chunks.get(chunks.size() - 1) instanceof InitAckChunk initAck)) {
            throw new IllegalStateException();
        }

        // A cookie of 4,000 bytes: the COOKIE ECHO carrying it cannot fit one packet
        var parameters = new java.util.ArrayList<com.github.auties00.sctp.packet.parameter.Parameter>(
                initAck.parameters().stream()
                        .filter(p -> !(p instanceof StateCookieParameter))
                        .toList());
        parameters.add(new StateCookieParameter(new byte[4000]));
        var rebuiltPacket = SctpPacket.builder(
                socketA.verificationTag(),
                options.localPort(),
                options.remotePort(),
                16_384)
                .add(new InitAckChunk(
                        initAck.initiateTag(),
                        initAck.aRwnd(),
                        initAck.nbrOutboundStreams(),
                        initAck.nbrInboundStreams(),
                        initAck.initialTsn(),
                        parameters))
                .build();
        socketA.handleInput(rebuiltPacket);

        var abortBytes = expectSentPacket(socketA.pollEvent());
        assertTrue(abortBytes.length <= options.mtu());
        var abort = assertInstanceOf(AbortChunk.class, SctpPacket.fromBytes(abortBytes, options).chunks().get(0));
        assertInstanceOf(com.github.auties00.sctp.packet.cause.ProtocolViolationErrorCause.class,
                abort.errorCauses().get(0));
        assertEquals(ErrorKind.PROTOCOL_VIOLATION, expectOnAborted(socketA.pollEvent()));
    }

    @Test
    void tamperedCookieCannotWidenTheNegotiatedCapabilities() throws Exception {
        var optionsA = defaultOptions().toBuilder().enableMessageInterleaving(true).build();
        var optionsZ = defaultOptions().toBuilder()
                .enableMessageInterleaving(false)
                .announcedMaximumIncomingStreams(10)
                .announcedMaximumOutgoingStreams(20)
                .build();
        var socketA = createSocket("A", optionsA);
        var socketZ = createSocket("Z", optionsZ);

        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> COOKIE_ECHO -> Z, with a cookie claiming interleaving, every stream and the
        // largest receiver window.
        var cookieEchoPacket = SctpPacket.fromBytes(expectSentPacket(socketA.pollEvent()), optionsA);
        var cookie = ((CookieEchoChunk) cookieEchoPacket.chunks().getFirst()).cookie().clone();
        Arrays.fill(cookie, 24, 28, (byte) 0xFF);
        cookie[37] = 1;
        Arrays.fill(cookie, 44, 48, (byte) 0xFF);
        socketZ.handleInput(SctpPacket.builder(
                        cookieEchoPacket.commonHeader().verificationTag(),
                        optionsA.localPort(),
                        optionsA.remotePort(),
                        optionsA.mtu())
                .add(new CookieEchoChunk(cookie))
                .build());

        var tcb = socketZ.association().tcb();
        assertEquals(SocketState.CONNECTED, socketZ.state());
        assertFalse(tcb.capabilities().messageInterleaving());
        assertEquals(10, tcb.capabilities().negotiatedMaximumIncomingStreams());
        assertEquals(20, tcb.capabilities().negotiatedMaximumOutgoingStreams());
        assertTrue(tcb.retransmissionQueue().rwnd() <= optionsZ.maxSendBufferSize());
    }

    @Test
    void establishConnectionLostCookieAck() {
        var options = defaultOptions();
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
        // A /lost/<- COOKIE_ACK <- Z
        expectSentPacket(socketZ.pollEvent());

        assertEquals(SocketState.CONNECTING, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        var expectedTimeout = SocketTime.zero().plus(options.t1CookieTimeout());
        assertEquals(expectedTimeout, socketA.pollTimeout());

        // This will make A re-send the COOKIE_ECHO
        socketA.advanceTime(expectedTimeout);

        // A -> COOKIE_ECHO -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- COOKIE_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnConnected(socketA.pollEvent());
        assertEquals(SocketState.CONNECTED, socketA.state());

        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void resendInitAndEstablishConnection() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.connect();
        // A -> INIT ->/lost/ Z
        expectSentPacket(socketA.pollEvent());

        var expectedTimeout = SocketTime.zero().plus(options.t1InitTimeout());
        assertEquals(expectedTimeout, socketA.pollTimeout());

        // This will make A re-send the COOKIE_ECHO
        socketA.advanceTime(expectedTimeout);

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

        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void resendingInitTooManyTimesAborts() {
        var options = defaultOptions();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);

        socketA.connect();
        // A -> INIT -> / lost/
        expectSentPacket(socketA.pollEvent());
        expectNoEvent(socketA.pollEvent());

        for (var i = 0; i < options.maxInitRetransmits().orElseThrow(); i++) {
            now = now.plus(options.t1InitTimeout().multipliedBy(1 << i));
            socketA.advanceTime(now);
            // A -> INIT -> / lost/
            expectSentPacket(socketA.pollEvent());
            expectNoEvent(socketA.pollEvent());
        }

        // Let the last retransmit expire as well.
        now = now.plus(options.t1InitTimeout()
                .multipliedBy(1 << options.maxInitRetransmits().orElseThrow()));
        socketA.advanceTime(now);

        assertEquals(ErrorKind.TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void resendCookieEchoAndEstablishConnection() {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> COOKIE_ECHO ->/lost/ Z
        expectSentPacket(socketA.pollEvent());

        assertEquals(SocketState.CONNECTING, socketA.state());
        assertEquals(SocketState.CLOSED, socketZ.state());

        var expectedTimeout = SocketTime.zero().plus(options.t1CookieTimeout());
        assertEquals(expectedTimeout, socketA.pollTimeout());

        // This will make A re-send the COOKIE_ECHO.
        socketA.advanceTime(expectedTimeout);

        // A -> COOKIE_ECHO -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectOnConnected(socketZ.pollEvent());
        // A <- COOKIE_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnConnected(socketA.pollEvent());

        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());
        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void resendingCookieEchoTooManyTimesAborts() {
        var options = defaultOptions();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // A -> COOKIE_ECHO ->/lost/ Z
        expectSentPacket(socketA.pollEvent());
        expectNoEvent(socketA.pollEvent());

        for (var i = 0; i < options.maxInitRetransmits().orElseThrow(); i++) {
            now = now.plus(options.t1CookieTimeout().multipliedBy(1 << i));
            socketA.advanceTime(now);
            // A -> COOKIE_ECHO ->/lost/ Z
            expectSentPacket(socketA.pollEvent());
            expectNoEvent(socketA.pollEvent());
        }

        // Let the last retransmit expire as well.
        now = now.plus(options.t1CookieTimeout()
                .multipliedBy(1 << options.maxInitRetransmits().orElseThrow()));
        socketA.advanceTime(now);

        assertEquals(ErrorKind.TOO_MANY_RETRIES, expectOnAborted(socketA.pollEvent()));
        expectNoEvent(socketA.pollEvent());
    }

    @Test
    void doesntSendMorePacketsUntilCookieAckHasBeenReceived() throws Exception {
        var options = defaultOptions();
        var now = SocketTime.zero();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        var payloadSize = options.mtu() + 100;
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[payloadSize])),
                SendOptions.defaults());
        socketA.connect();
        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // A -> COOKIE_ECHO ->/lost/ Z
        var packetBytes = expectSentPacket(socketA.pollEvent());
        var packet = SctpPacket.fromBytes(packetBytes, options);
        assertInstanceOf(CookieEchoChunk.class, packet.chunks().get(0));
        assertInstanceOf(DataChunk.class, packet.chunks().get(1));
        expectNoEvent(socketA.pollEvent());

        // There are DATA chunks in the sent packet (that was lost), which means that the T3-RTX
        // timer is running, but as the socket is in `CookieEcho` state, it will be T1-COOKIE that
        // drives retransmissions, so when the T3-RTX expires, nothing should be retransmitted.

        assertTrue(options.rtoInitial().compareTo(options.t1CookieTimeout()) < 0);
        now = now.plus(options.rtoInitial());
        socketA.advanceTime(now);
        expectNoEvent(socketA.pollEvent());

        // When T1-COOKIE expires, both the COOKIE-ECHO and DATA should be present.
        now = now.plus(options.t1CookieTimeout()).minus(options.rtoInitial());
        socketA.advanceTime(now);
        packetBytes = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(packetBytes, options);
        assertInstanceOf(CookieEchoChunk.class, packet.chunks().get(0));
        assertInstanceOf(DataChunk.class, packet.chunks().get(1));
        expectNoEvent(socketA.pollEvent());

        // COOKIE_ECHO has exponential backoff.
        now = now.plus(options.t1CookieTimeout().multipliedBy(2));
        socketA.advanceTime(now);

        // A -> COOKIE_ECHO -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectOnConnected(socketZ.pollEvent());
        // A <- COOKIE_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnConnected(socketA.pollEvent());

        exchangePackets(socketA, socketZ);

        var message = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), message.streamId());
        assertEquals(payloadSize, message.payload().remaining());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void flushesSendQueueImmediatelyUponReceivingCookieAck() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        var payloadSize = options.mtu() + 100;
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[payloadSize])),
                SendOptions.defaults());
        socketA.connect();

        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        // A -> COOKIE_ECHO -> Z (bundled with the first DATA chunk)
        var packet = expectSentPacket(socketA.pollEvent());
        var parsedPacket = SctpPacket.fromBytes(packet, options);
        assertInstanceOf(CookieEchoChunk.class, parsedPacket.chunks().get(0));
        assertInstanceOf(DataChunk.class, parsedPacket.chunks().get(1));

        // Verify that socket_a does not produce any further SendPacket events right away
        // (respecting the 1-packet limit while in COOKIE-ECHOED state).
        expectNoEvent(socketA.pollEvent());

        // Z -> COOKIE_ACK -> A
        socketZ.handleInput(packet);
        expectOnConnected(socketZ.pollEvent());
        var cookieAckPacket = expectSentPacket(socketZ.pollEvent());

        // Inject the COOKIE_ACK into socket_a
        socketA.handleInput(cookieAckPacket);
        expectOnConnected(socketA.pollEvent());

        // Receiving the COOKIE_ACK should allow more data to be sent.
        packet = expectSentPacket(socketA.pollEvent());
        parsedPacket = SctpPacket.fromBytes(packet, options);
        assertInstanceOf(DataChunk.class, parsedPacket.chunks().get(0));

        // Inject the remaining data chunk to Z
        socketZ.handleInput(packet);

        exchangePackets(socketA, socketZ);

        var message = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), message.streamId());
        assertEquals(payloadSize, message.payload().remaining());
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void establishConnectionWhileSendingData() throws Exception {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.connect();
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[]{1, 2})),
                SendOptions.defaults());

        // A -> INIT -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        // A <- INIT_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        // A -> COOKIE_ECHO + DATA -> Z
        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));
        expectOnConnected(socketZ.pollEvent());
        // A <- COOKIE_ACK <- Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));
        expectOnConnected(socketA.pollEvent());
        assertEquals(SocketState.CONNECTED, socketA.state());
        assertEquals(SocketState.CONNECTED, socketZ.state());

        var msg = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), msg.streamId());
        assertArrayEquals(new byte[]{1, 2}, toArray(msg.payload()));

        // A -> SACK -> Z
        socketA.handleInput(expectSentPacket(socketZ.pollEvent()));

        expectNoEvent(socketA.pollEvent());
        expectNoEvent(socketZ.pollEvent());
    }

    @Test
    void resentInitHasSameParameters() throws PacketParseException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);

        socketA.connect();
        // A -> INIT -> Z
        var packet1 = expectSentPacket(socketA.pollEvent());
        expectNoEvent(socketA.pollEvent());

        var now = socketA.pollTimeout();
        socketA.advanceTime(now);

        var packet2 = expectSentPacket(socketA.pollEvent());
        expectNoEvent(socketA.pollEvent());

        var parsed1 = SctpPacket.fromBytes(packet1, options);
        var parsed2 = SctpPacket.fromBytes(packet2, options);

        var init1 = assertInstanceOf(InitChunk.class, parsed1.chunks().getFirst());
        var init2 = assertInstanceOf(InitChunk.class, parsed2.chunks().getFirst());
        assertEquals(init1.initialTsn(), init2.initialTsn());
        assertEquals(init1.initiateTag(), init2.initiateTag());
    }

    @Test
    void resentInitAckHasDifferentParameters() throws PacketParseException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        socketA.connect();
        // A -> INIT -> Z
        var firstPacket = expectSentPacket(socketA.pollEvent());
        socketZ.handleInput(firstPacket);
        // A <- INIT_ACK <- Z
        var initAckPacket1 = expectSentPacket(socketZ.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        // Get another INIT_ACK;
        socketZ.handleInput(firstPacket);
        var initAckPacket2 = expectSentPacket(socketZ.pollEvent());
        expectNoEvent(socketZ.pollEvent());

        var packet1 = SctpPacket.fromBytes(initAckPacket1, options);
        var packet2 = SctpPacket.fromBytes(initAckPacket2, options);

        var initAck1 = assertInstanceOf(InitAckChunk.class, packet1.chunks().getFirst());
        var initAck2 = assertInstanceOf(InitAckChunk.class, packet2.chunks().getFirst());
        assertNotEquals(initAck1.initialTsn(), initAck2.initialTsn());
        assertNotEquals(initAck1.initiateTag(), initAck2.initiateTag());
    }

    @Test
    void connectionCanContinueFromFirstInitAck() throws SendException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        var payload = new byte[options.mtu() + 20];
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())),
                SendOptions.defaults());

        socketA.connect();
        // A -> INIT -> Z
        var initPacket = expectSentPacket(socketA.pollEvent());
        // Extract two INIT-ACKs.
        socketZ.handleInput(initPacket);
        var initAckPacket1 = expectSentPacket(socketZ.pollEvent());
        socketZ.handleInput(initPacket);
        var initAckPacket2 = expectSentPacket(socketZ.pollEvent());
        assertFalse(Arrays.equals(initAckPacket1, initAckPacket2));

        // A <- INIT_ACK <- Z
        socketA.handleInput(initAckPacket1);

        var events = exchangePackets(socketA, socketZ);
        assertTrue(events.eventsA().stream().anyMatch(e -> e instanceof SocketEvent.Connected));
        assertTrue(events.eventsZ().stream().anyMatch(e -> e instanceof SocketEvent.Connected));

        var message = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), message.streamId());
        assertArrayEquals(payload, toArray(message.payload()));
    }

    @Test
    void connectionCanContinueFromSecondInitAck() throws SendException {
        var options = defaultOptions();

        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        var payload = new byte[options.mtu() + 20];
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(payload.clone())),
                SendOptions.defaults());

        socketA.connect();
        // A -> INIT -> Z
        var initPacket = expectSentPacket(socketA.pollEvent());
        // Extract two INIT-ACKs.
        socketZ.handleInput(initPacket);
        var initAckPacket1 = expectSentPacket(socketZ.pollEvent());
        socketZ.handleInput(initPacket);
        var initAckPacket2 = expectSentPacket(socketZ.pollEvent());
        assertFalse(Arrays.equals(initAckPacket1, initAckPacket2));

        // A <- INIT_ACK <- Z
        socketA.handleInput(initAckPacket2);

        var events = exchangePackets(socketA, socketZ);
        assertTrue(events.eventsA().stream().anyMatch(e -> e instanceof SocketEvent.Connected));
        assertTrue(events.eventsZ().stream().anyMatch(e -> e instanceof SocketEvent.Connected));

        var message = socketZ.nextMessage().orElseThrow();
        assertEquals(new StreamId(1), message.streamId());
        assertArrayEquals(payload, toArray(message.payload()));
        assertTrue(socketZ.nextMessage().isEmpty());
    }

    @Test
    void establishSimultaneousConnectionWithLostData() throws SendException, PacketParseException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        // Queue data on A
        socketA.send(new Message(new StreamId(1), new PayloadProtocolId(1),
                ByteBuffer.wrap("hello".getBytes(StandardCharsets.UTF_8))), SendOptions.defaults());

        socketA.connect();
        socketZ.connect();

        // A -> INIT -> Z
        var packetAInit = expectSentPacket(socketA.pollEvent());
        // Z -> INIT -> A
        var packetZInit = expectSentPacket(socketZ.pollEvent());

        // A <- INIT
        socketA.handleInput(packetZInit);
        // A -> INIT_ACK
        var packetAInitAck = expectSentPacket(socketA.pollEvent());

        // Z <- INIT
        socketZ.handleInput(packetAInit);
        // Z -> INIT_ACK
        var packetZInitAck = expectSentPacket(socketZ.pollEvent());

        // A <- INIT_ACK
        socketA.handleInput(packetZInitAck);
        // A -> COOKIE_ECHO + DATA.
        var packetACookieEcho = expectSentPacket(socketA.pollEvent());
        // Verify it contains DATA
        var packet = SctpPacket.fromBytes(packetACookieEcho, options);
        assertTrue(packet.chunks().stream().anyMatch(c -> c instanceof DataChunk));

        // DROP packet_a_cookie_echo. Z does not receive it.

        // Z <- INIT_ACK
        socketZ.handleInput(packetAInitAck);
        // Z -> COOKIE_ECHO
        var packetZCookieEcho = expectSentPacket(socketZ.pollEvent());

        // A <- COOKIE_ECHO. A should enter Established.
        socketA.handleInput(packetZCookieEcho);
        expectOnConnected(socketA.pollEvent());
        // A -> COOKIE_ACK
        var packetACookieAck = expectSentPacket(socketA.pollEvent());

        // Z <- COOKIE_ACK. Z should enter Established.
        socketZ.handleInput(packetACookieAck);
        expectOnConnected(socketZ.pollEvent());

        // Now A should retransmit the lost DATA after RTO.
        var timeout = socketA.pollTimeout();
        assertNotEquals(SocketTime.infiniteFuture(), timeout);
        socketA.advanceTime(timeout);

        // A -> DATA (Retransmission)
        var packetRetransmit = expectSentPacket(socketA.pollEvent());
        packet = SctpPacket.fromBytes(packetRetransmit, options);
        assertTrue(packet.chunks().stream().anyMatch(c -> c instanceof DataChunk));

        // Z <- DATA
        socketZ.handleInput(packetRetransmit);

        // Z should have received the message
        var msg = socketZ.nextMessage().orElseThrow();
        assertArrayEquals("hello".getBytes(StandardCharsets.UTF_8), toArray(msg.payload()));
    }
}
