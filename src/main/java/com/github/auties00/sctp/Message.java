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

package com.github.auties00.sctp;

import java.nio.ByteBuffer;
import java.util.Objects;

/**
 * An SCTP message is a group of bytes sent and received as a whole on a specified stream
 * identifier ({@code streamId}), and with a payload protocol identifier
 * ({@code payloadProtocol}).
 *
 * <p><strong>Payload ownership contract.</strong> The payload buffer is never defensively
 * copied; instead, ownership follows the direction of the message:
 * <ul>
 *   <li><strong>Sending:</strong> the bytes between the buffer's {@link ByteBuffer#position()
 *       position} and {@link ByteBuffer#limit() limit} at construction time are the message
 *       payload, and the library takes ownership of them when the message is handed to a send
 *       operation: the caller must not modify the buffer's content, position or limit
 *       afterwards. The library never modifies the buffer itself (its position is left
 *       untouched). Callers typically wrap an array they no longer touch with
 *       {@link ByteBuffer#wrap(byte[])}; both heap and direct buffers are accepted.</li>
 *   <li><strong>Receiving:</strong> the payload is a {@linkplain ByteBuffer#isReadOnly()
 *       read-only} buffer lent by the socket. It is valid until the next message is retrieved
 *       from the socket; reading it after that point is undefined behavior. Callers that need
 *       to keep the bytes must copy them out before retrieving the next message.</li>
 * </ul>
 *
 * <p>Received messages additionally carry the {@linkplain #stream() stream handle} they arrived
 * on, closing the receive&rarr;reply loop without raw identifiers:
 * {@code message.stream().send(payloadProtocol, reply)}.
 *
 * <p>{@code equals} and {@code hashCode} follow {@link ByteBuffer}'s content-based semantics:
 * two messages are equal when their identifiers match and their payloads contain the same
 * remaining bytes. The stream handle of a received message does not participate in equality.
 *
 * <p>This type is immutable (though the payload buffer's content is only as immutable as the
 * contract above guarantees) and, as such, safe to share across threads.
 */
public final class Message {
    private final StreamId streamId;
    private final PayloadProtocolId payloadProtocol;
    private final ByteBuffer payload;

    /**
     * The stream handle a received message arrived on, or {@code null} for messages constructed
     * by the application.
     */
    private final SctpStream stream;

    /**
     * Creates a message to send.
     *
     * @param streamId        the stream identifier to which the message is sent
     * @param payloadProtocol the payload protocol identifier (PPID) associated with the message
     * @param payload         the payload of the message; not copied, see the ownership contract
     *                        above
     * @throws NullPointerException if any argument is {@code null}
     */
    public Message(StreamId streamId, PayloadProtocolId payloadProtocol, ByteBuffer payload) {
        this(streamId, payloadProtocol, payload, null);
    }

    /**
     * Creates a message, optionally bound to the receiving stream handle. Used by the endpoints
     * to build received messages.
     *
     * @param streamId        the stream identifier the message belongs to
     * @param payloadProtocol the payload protocol identifier (PPID) associated with the message
     * @param payload         the payload of the message; not copied
     * @param stream          the stream handle the message arrived on, or {@code null} for
     *                        messages constructed by the application
     * @throws NullPointerException if {@code streamId}, {@code payloadProtocol} or
     *                              {@code payload} is {@code null}
     */
    Message(StreamId streamId, PayloadProtocolId payloadProtocol, ByteBuffer payload,
            SctpStream stream) {
        this.streamId = Objects.requireNonNull(streamId, "streamId");
        this.payloadProtocol = Objects.requireNonNull(payloadProtocol, "payloadProtocol");
        this.payload = Objects.requireNonNull(payload, "payload");
        this.stream = stream;
    }

    /**
     * Returns the stream identifier to which the message is sent, or on which it was received.
     *
     * @return the stream identifier; never {@code null}
     */
    public StreamId streamId() {
        return streamId;
    }

    /**
     * Returns the payload protocol identifier (PPID) associated with the message.
     *
     * @return the payload protocol identifier; never {@code null}
     */
    public PayloadProtocolId payloadProtocol() {
        return payloadProtocol;
    }

    /**
     * Returns the payload of the message; never copied, see the ownership contract above.
     *
     * @return the payload; never {@code null}
     */
    public ByteBuffer payload() {
        return payload;
    }

    /**
     * Returns the handle of the stream a received message arrived on, so that a reply can be
     * sent without going back through raw stream identifiers:
     * {@code message.stream().send(payloadProtocol, reply)}. The handle is the receiving
     * endpoint's own refinement ({@link SctpSocket.Stream} or {@link SctpChannel.Stream}) and
     * follows its thread-safety rules.
     *
     * <p>Only messages returned by a receive operation carry a stream handle; a message
     * constructed by the application is not bound to an endpoint.
     *
     * @return the stream handle the message was received on
     * @throws IllegalStateException if this message was not returned by a receive operation
     */
    public SctpStream stream() {
        if (stream == null) {
            throw new IllegalStateException(
                    "only received messages carry a stream handle; this message was constructed "
                            + "by the application");
        }
        return stream;
    }

    /**
     * Returns whether the provided object is a message with equal identifiers and a payload with
     * the same remaining bytes ({@link ByteBuffer}'s content-based semantics).
     *
     * @param object the object to compare this message to
     * @return true if the provided object is equal to this message
     */
    @Override
    public boolean equals(Object object) {
        return object instanceof Message that
                && streamId.equals(that.streamId)
                && payloadProtocol.equals(that.payloadProtocol)
                && payload.equals(that.payload);
    }

    /**
     * Returns a hash code combining the identifiers and the payload's content-based hash.
     *
     * @return a hash code for this message
     */
    @Override
    public int hashCode() {
        return Objects.hash(streamId, payloadProtocol, payload);
    }

    /**
     * Returns a string representation carrying the identifiers and the payload buffer.
     *
     * @return a string representation of this message
     */
    @Override
    public String toString() {
        return "Message[streamId=" + streamId
                + ", payloadProtocol=" + payloadProtocol
                + ", payload=" + payload + "]";
    }
}
