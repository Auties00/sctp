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
import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.exception.SendException;
import com.github.auties00.sctp.association.SendOptions;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.EventAssertions.expectLifecycleEnd;
import static com.github.auties00.sctp.support.EventAssertions.expectOnError;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Integration tests for send-side validation: empty and oversized payload rejection, the runtime
 * max-message-size mutator, and per-stream send-queue limits. Ported from
 * {@code socket/socket_tests.rs}.
 */
class SendValidationTest {
    @Test
    void setMaxMessageSize() {
        var socketA = createSocket("A", defaultOptions());
        socketA.setMaxMessageSize(42);
        assertEquals(42, socketA.options().maxMessageSize());
    }

    @Test
    void respectsPerStreamQueueLimit() throws SendException {
        var options = defaultOptions().toBuilder()
                .maxSendBufferSize(4000)
                .perStreamSendQueueLimit(1000)
                .build();
        var socket = createSocket("A", options);
        var lifecycleId = new LifecycleId(123);
        var s = SendOptions.builder().lifecycleId(lifecycleId).build();

        socket.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[600])), s);
        socket.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[600])), s);
        assertThrows(SendException.ResourceExhaustion.class,
                () -> socket.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[600])), s));
        assertEquals(lifecycleId, expectLifecycleEnd(socket.pollEvent()));
        assertEquals(ErrorKind.RESOURCE_EXHAUSTION, expectOnError(socket.pollEvent()));

        // The per-stream limit for SID=1 is reached, but not SID=2.
        socket.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[600])), s);
        socket.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[600])), s);
        assertThrows(SendException.ResourceExhaustion.class,
                () -> socket.send(new Message(new StreamId(2), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[600])), s));
        assertEquals(lifecycleId, expectLifecycleEnd(socket.pollEvent()));
        assertEquals(ErrorKind.RESOURCE_EXHAUSTION, expectOnError(socket.pollEvent()));
    }

    @Test
    void cannotSendEmptyMessages() {
        var socket = createSocket("A", defaultOptions());

        var lifecycleId = new LifecycleId(123);
        var s = SendOptions.builder().lifecycleId(lifecycleId).build();
        assertThrows(SendException.EmptyPayload.class,
                () -> socket.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[0])), s));

        assertEquals(lifecycleId, expectLifecycleEnd(socket.pollEvent()));
        assertEquals(ErrorKind.PROTOCOL_VIOLATION, expectOnError(socket.pollEvent()));
    }

    @Test
    void cannotSendTooLargeMessage() {
        var options = defaultOptions().toBuilder()
                .maxMessageSize(100)
                .build();
        var socket = createSocket("A", options);

        var lifecycleId = new LifecycleId(123);
        var s = SendOptions.builder().lifecycleId(lifecycleId).build();
        assertThrows(SendException.MessageTooLarge.class,
                () -> socket.send(new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(new byte[101])), s));

        assertEquals(lifecycleId, expectLifecycleEnd(socket.pollEvent()));
        assertEquals(ErrorKind.PROTOCOL_VIOLATION, expectOnError(socket.pollEvent()));
    }
}
