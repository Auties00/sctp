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
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.util.List;

import static com.github.auties00.sctp.support.EventAssertions.expectSentPacket;
import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Integration tests for one peer closing and reconnecting over an existing association, including
 * reconnects with pending in-flight data or a pending stream reset. Ported from
 * {@code socket/socket_tests.rs}.
 */
class ReconnectTest {
    @Test
    void onePeerReconnects() {
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());

        connectSockets(socketA, socketZ);

        socketA.close();
        assertEquals(SocketState.CLOSED, socketA.state());

        socketA.connect();
        exchangePackets(socketA, socketZ);
    }

    @Test
    void onePeerReconnectsWithPendingData() throws SendException {
        var options = defaultOptions();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);

        connectSockets(socketA, socketZ);

        // Let's be evil here: reconnect while a fragmented packet was about to be sent. The
        // receiving side should get it in full.
        socketA.send(
                new Message(new StreamId(1), new PayloadProtocolId(51), ByteBuffer.wrap(new byte[options.mtu() * 10])),
                SendOptions.defaults());

        socketZ.handleInput(expectSentPacket(socketA.pollEvent()));

        // Create a new association, z2, and don't use z anymore.
        var socketZ2 = createSocket("Z2", options);

        socketZ2.connect();

        // Retransmit and handle the rest. As there will be some chunks in-flight that have the
        // wrong verification tag, those will yield errors.
        exchangePackets(socketA, socketZ2);

        var message = socketZ2.nextMessage().orElseThrow();
        assertEquals(new PayloadProtocolId(51), message.payloadProtocol());
        assertTrue(socketZ2.nextMessage().isEmpty());
    }

    @Test
    void reconnectSocketWithPendingStreamReset() throws ResetStreamsException {
        // This is an issue found by fuzzing, and doesn't really make sense in WebRTC data channels
        // as a SCTP connection is never ever closed and then reconnected. SCTP connections are
        // closed when the peer connection is deleted, and then it doesn't do more with SCTP.
        var socketA = createSocket("A", defaultOptions());
        var socketZ = createSocket("Z", defaultOptions());

        connectSockets(socketA, socketZ);

        socketA.resetStreams(List.of(new StreamId(1)));

        socketA.close();
        assertEquals(SocketState.CLOSED, socketA.state());

        socketA.connect();
        exchangePackets(socketA, socketZ);

        socketA.resetStreams(List.of(new StreamId(2)));
    }
}
