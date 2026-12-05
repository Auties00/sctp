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

package com.github.auties00.sctp;

import com.github.auties00.sctp.exception.AssociationAbortedException;
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.exception.SendException;

import java.nio.ByteBuffer;
import java.time.Duration;

/**
 * A handle for one outgoing SCTP stream: every per-stream operation (sending, resetting,
 * prioritization and buffer inspection) lives here.
 *
 * <p>This is the contract shared by the two transport-owning endpoint types of this library.
 * Handles are obtained with {@link SctpSocket#selectStream(StreamId)} or
 * {@link SctpChannel#selectStream(StreamId)}, and each endpoint returns its own refinement:
 * <ul>
 *   <li>{@link SctpSocket.Stream}, <em>blocking</em>: send operations block while the send
 *       buffer is full (backpressure), {@link #reset()} blocks for the RE-CONFIG round-trip, and
 *       the {@linkplain SctpSocket.SendRequest send request} adds the streaming and tracked
 *       terminals that need a thread to block.</li>
 *   <li>{@link SctpChannel.Stream}, <em>non-blocking</em>: send operations either enqueue
 *       immediately or throw {@link SendException.ResourceExhaustion}, {@link #reset()} only
 *       initiates the reset, and the {@linkplain SctpChannel.SendRequest send request} adds the
 *       {@code lifecycleId} knob for event-driven delivery tracking.</li>
 * </ul>
 * The methods declared here carry the union of both refinements' checked exceptions; each
 * refinement narrows its {@code throws} clauses to what it can actually throw.
 *
 * <p>Handles are cheap, stateless views over their endpoint: selecting the same stream twice
 * returns an equivalent handle, and a handle stays usable for as long as its endpoint is open.
 * Their thread-safety is that of the owning endpoint: handles of an {@link SctpSocket} are safe
 * to share across threads, handles of an {@link SctpChannel} are confined to the channel's
 * thread.
 *
 * <p><strong>Payload ownership.</strong> {@link ByteBuffer} payloads follow the {@link Message}
 * lend contract: the bytes between the buffer's position and limit are handed over to the
 * endpoint, which never mutates the buffer but assumes the content stays untouched from the
 * moment the send operation is invoked.
 */
public interface SctpStream {
    /**
     * Returns the identifier of this stream.
     *
     * @return the stream identifier
     */
    StreamId id();

    /**
     * Sends a message on this stream with default attributes: ordered, fully reliable delivery.
     * Equivalent to {@code prepareSend(payloadProtocol).send(payload)}.
     *
     * <p>The call returns once the message is enqueued (not once it is delivered). On an
     * {@link SctpSocket} it blocks while the send buffer is full; on an {@link SctpChannel} it
     * never blocks and throws {@link SendException.ResourceExhaustion} instead.
     *
     * @param payloadProtocol the payload protocol identifier of the message
     * @param payload         the payload; the remaining bytes are handed over to the endpoint
     *                        and must not be modified afterwards
     * @throws SendException               if the message fails validation: the payload is empty
     *                                     or exceeds the configured maximum message size, the
     *                                     endpoint is shutting down, or, on an
     *                                     {@link SctpChannel} only, the send buffer is full
     * @throws AssociationAbortedException if the association dies before the message could be
     *                                     enqueued (blocking endpoints only)
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     *                                     (blocking endpoints only)
     */
    void send(PayloadProtocolId payloadProtocol, ByteBuffer payload)
            throws SendException, AssociationAbortedException, InterruptedException;

    /**
     * Starts building a send with explicit attributes: delivery order, lifetime and
     * retransmission limits. The returned request is completed by one of its payload-typed
     * terminals; each endpoint's stream refinement narrows the returned type to its own request
     * flavor.
     *
     * @param payloadProtocol the payload protocol identifier of the message
     * @return a new send request
     * @throws NullPointerException if {@code payloadProtocol} is {@code null}
     */
    SendRequest prepareSend(PayloadProtocolId payloadProtocol);

    /**
     * Creates a message bound to this stream, for cross-stream batch sends through
     * {@link SctpSocket#send(Message...)}. Nothing is sent by this method.
     *
     * @param payloadProtocol the payload protocol identifier of the message
     * @param payload         the payload; the remaining bytes are handed over to the endpoint
     *                        when the message is passed to a send operation
     * @return the message, bound to this stream
     */
    Message message(PayloadProtocolId payloadProtocol, ByteBuffer payload);

    /**
     * Resets this outgoing stream (RFC 6525): enqueued messages that have not started
     * transmitting are discarded, the message currently transmitting (if any) completes, and the
     * stream's sequence numbers restart from zero once the peer accepts. When the peer sees the
     * reset it typically resets its own corresponding outgoing stream.
     *
     * <p>On an {@link SctpSocket} this call blocks for the full RE-CONFIG round-trip and returns
     * once the peer has performed the reset; on an {@link SctpChannel} it only initiates the
     * round-trip, whose outcome is reported through the polled
     * {@link SocketEvent.StreamsResetPerformed}/{@link SocketEvent.StreamsResetFailed} events.
     *
     * @throws ResetStreamsException       if the endpoint is not connected
     *                                     ({@link ResetStreamsException.NotConnected}), the peer
     *                                     does not support stream resetting
     *                                     ({@link ResetStreamsException.NotSupported}), or, on
     *                                     an {@link SctpSocket} only, the peer denied the
     *                                     request ({@link ResetStreamsException.Failed})
     * @throws AssociationAbortedException if the association dies during the round-trip
     *                                     (blocking endpoints only)
     * @throws InterruptedException        if the calling thread is interrupted while blocked
     *                                     (blocking endpoints only)
     */
    void reset() throws ResetStreamsException, AssociationAbortedException, InterruptedException;

    /**
     * Sets the priority of this stream, used to schedule it against other streams when producing
     * data. Streams are scheduled by weighted fair queuing (RFC 8260) with the priority as the
     * weight: on message boundaries, or per fragment when message interleaving is negotiated.
     *
     * @param priority the new priority, an unsigned 16-bit value
     * @return this stream, for chaining
     * @throws IllegalArgumentException if {@code priority} is not in {@code [0, 65535]}
     */
    SctpStream setPriority(int priority);

    /**
     * Returns the priority of this stream. The initial value is the endpoint's default stream
     * priority.
     *
     * @return the priority, an unsigned 16-bit value
     */
    int priority();

    /**
     * Returns the number of payload bytes enqueued on this stream and not yet handed to the
     * transmission machinery.
     *
     * @return the buffered amount, in bytes
     */
    int bufferedAmount();

    /**
     * A send under construction on one stream: attributes are set fluently, then a payload-typed
     * terminal performs the send. This is the contract shared by the two endpoint flavors;
     * {@link SctpSocket.SendRequest} adds the blocking streaming and tracked terminals, while
     * {@link SctpChannel.SendRequest} adds the {@code lifecycleId} knob and never blocks.
     *
     * <p>A request has the thread-safety of its endpoint and is not safe to configure
     * concurrently; each terminal reads the attributes once when invoked, so a fully configured
     * request may be reused for several sends.
     */
    interface SendRequest {
        /**
         * Sets whether the message is delivered to the peer's application in send order relative
         * to other ordered messages on the same stream. Defaults to {@code true}; unordered
         * messages ({@code false}) are delivered as soon as they are complete.
         *
         * @param ordered whether the message is delivered in order
         * @return this request, for chaining
         */
        SendRequest ordered(boolean ordered);

        /**
         * Limits how long the message may remain in transit: when the lifetime elapses before
         * the message is fully sent and acknowledged, the message is abandoned and the peer told
         * to skip it (RFC 3758 partial reliability, which the peer must support). Without a
         * lifetime the message is fully reliable.
         *
         * @param lifetime the lifetime; must not be negative
         * @return this request, for chaining
         * @throws NullPointerException     if {@code lifetime} is {@code null}
         * @throws IllegalArgumentException if {@code lifetime} is negative
         */
        SendRequest lifetime(Duration lifetime);

        /**
         * Limits how many times each fragment of the message may be retransmitted: when the
         * limit is exceeded the message is abandoned and the peer told to skip it (RFC 3758
         * partial reliability, which the peer must support). Without a limit, or with a limit of
         * {@code 65535}, retransmissions are unlimited.
         *
         * @param maxRetransmissions the retransmission limit, an unsigned 16-bit value
         * @return this request, for chaining
         * @throws IllegalArgumentException if {@code maxRetransmissions} is not in
         *                                  {@code [0, 65535]}
         */
        SendRequest maxRetransmissions(int maxRetransmissions);

        /**
         * Sends the message with the configured attributes. The call returns once the message is
         * enqueued (not once it is delivered). On an {@link SctpSocket} it blocks while the send
         * buffer is full; on an {@link SctpChannel} it never blocks and throws
         * {@link SendException.ResourceExhaustion} instead.
         *
         * @param payload the payload; the remaining bytes are handed over to the endpoint and
         *                must not be modified afterwards
         * @throws SendException               if the message fails validation: the payload is
         *                                     empty or exceeds the configured maximum message
         *                                     size, the endpoint is shutting down, or, on an
         *                                     {@link SctpChannel} only, the send buffer is full
         * @throws AssociationAbortedException if the association dies before the message could
         *                                     be enqueued (blocking endpoints only)
         * @throws InterruptedException        if the calling thread is interrupted while blocked
         *                                     (blocking endpoints only)
         */
        void send(ByteBuffer payload)
                throws SendException, AssociationAbortedException, InterruptedException;
    }
}
