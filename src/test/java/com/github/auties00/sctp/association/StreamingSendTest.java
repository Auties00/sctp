// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.transmit.SendQueue;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Engine-level tests of the streaming-send machinery
 * ({@link Socket#startStreamingSend(StreamId, PayloadProtocolId, SendOptions)} and friends), a
 * Java-only feature with no Rust counterpart: mid-production failure modes must abandon the
 * unfinished message through the RFC 3758 partial-reliability machinery so that the receiver's
 * ordered stream is never left waiting forever for an ending fragment.
 */
class StreamingSendTest {
    private static final StreamId STREAM = new StreamId(1);
    private static final PayloadProtocolId PPID = new PayloadProtocolId(53);

    @Test
    void expiredStreamingMessageIsAbandonedWithForwardTsnEvenAfterFragmentsWereAcked() {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);

        // Start a streaming message with a 30 second lifetime and produce (and fully ack) its
        // first fragment, so nothing of it remains in the outstanding-data window
        SendQueue.StreamingMessage handle;
        try {
            handle = socketA.startStreamingSend(STREAM, PPID,
                    SendOptions.builder().lifetime(Duration.ofSeconds(30)).build());
            socketA.pushStreamingSend(handle, new byte[100]);
        } catch (SendException exception) {
            throw new AssertionError(exception);
        }
        exchangePackets(socketA, socketZ);
        assertTrue(handle.hasProducedFragments());

        // The producer stalls past the lifetime
        var expired = new SocketTime(Duration.ofSeconds(31).toNanos());
        socketA.advanceTime(expired);
        socketZ.advanceTime(expired);

        // The next send on the stream trips the expiry branch: the unfinished streaming message
        // must be abandoned through the partial-reliability machinery (FORWARD-TSN), so the
        // receiver skips it instead of holding the ordered stream forever
        try {
            socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[]{1, 2, 3})),
                    SendOptions.defaults());
        } catch (SendException exception) {
            throw new AssertionError(exception);
        }
        exchangePackets(socketA, socketZ);

        assertFalse(handle.isActive(), "the expired streaming message must leave the queue");
        assertEquals(1, socketZ.messagesReadyCount(),
                "the peer must skip the expired unfinished message and deliver the next one");
        var delivered = socketZ.nextMessage().orElseThrow();
        assertEquals(STREAM, delivered.streamId());
        assertEquals(3, toArray(delivered.payload()).length);
    }

    @Test
    void streamingPushIsRejectedOnceShutdownStarted() {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);

        SendQueue.StreamingMessage handle;
        try {
            handle = socketA.startStreamingSend(STREAM, PPID, SendOptions.defaults());
            socketA.pushStreamingSend(handle, new byte[100]);
        } catch (SendException exception) {
            throw new AssertionError(exception);
        }
        exchangePackets(socketA, socketZ);

        // RFC 9260 section 9.2: no new user data once shutdown is initiated. A push racing the
        // shutdown must be rejected (and the unfinished message abandoned), not silently put on
        // the wire after the SHUTDOWN chunk
        socketA.shutdown();
        assertThrows(SendException.ShuttingDown.class,
                () -> socketA.pushStreamingSend(handle, new byte[100]));
        assertFalse(handle.isActive(), "the rejected streaming message must be abandoned");
        assertThrows(SendException.ShuttingDown.class,
                () -> socketA.finishStreamingSend(handle, new byte[1]));
    }
}
