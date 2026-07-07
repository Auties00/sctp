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

import java.io.Serial;
import java.io.Serializable;
import java.util.List;

/**
 * The point-in-time capture of a quiescent association, produced by
 * {@link SctpSocket#suspend(java.time.Duration)} and {@link SctpChannel#suspend()} and consumed
 * by the builders' {@code resume(...)} terminals, possibly in another process. Treat it as
 * opaque: do not inspect or alter it except to move it.
 *
 * <p>The whole record tree is {@link Serializable}, so Java-to-Java transfer works out of the box
 * with {@link java.io.ObjectOutputStream}/{@link java.io.ObjectInputStream}: no custom codec is
 * required. Because these are records, deserialization re-runs the canonical constructors, so
 * every construction-time invariant (such as the defensive immutable copies of the stream lists)
 * holds for deserialized instances too. When a capture crosses a trust boundary, deserialize it
 * with an {@link java.io.ObjectInputFilter} restricted to this record tree and the JDK types it
 * uses, as with any Java deserialization.
 *
 * <p>A capture has a single owner: the suspended socket has already retired, and exactly one
 * socket may resume from it. Never resume the same instance in two processes: both would present
 * the same verification tags and sequence numbers to the peer, corrupting the association.
 *
 * <p>The field semantics are a cross-implementation contract, byte-compatible with the C++
 * dcSCTP implementation. Unsigned 32-bit fields are stored as non-negative {@code long} values;
 * {@link #tieTag()} holds the raw unsigned 64-bit bits and is opaque.
 *
 * @param socketState         the state of the socket when the snapshot was taken
 * @param myVerificationTag   the verification tag chosen by the local peer (unsigned 32-bit)
 * @param myInitialTsn        the initial TSN chosen by the local peer (unsigned 32-bit)
 * @param peerVerificationTag the verification tag chosen by the remote peer (unsigned 32-bit)
 * @param peerInitialTsn      the initial TSN chosen by the remote peer (unsigned 32-bit)
 * @param tieTag              the tie tag of the association, as raw unsigned 64-bit bits (opaque)
 * @param capabilities        the negotiated capabilities of the association
 * @param transmission        the transmission (sender) state
 * @param receive             the receive state
 */
public record SuspendedAssociation(
        State socketState,
        long myVerificationTag,
        long myInitialTsn,
        long peerVerificationTag,
        long peerInitialTsn,
        long tieTag,
        Capabilities capabilities,
        Transmission transmission,
        Receive receive) implements Serializable {
    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * The state of a socket as captured in an {@link SuspendedAssociation} snapshot.
     */
    public enum State {
        /**
         * The socket was closed when the snapshot was taken.
         */
        CLOSED,

        /**
         * The socket was connected when the snapshot was taken.
         */
        CONNECTED
    }

    /**
     * The negotiated capabilities of the association, as captured in the snapshot.
     *
     * @param partialReliability                whether both peers support partial reliability
     *                                          (RFC 3758)
     * @param messageInterleaving               whether both peers support message interleaving
     *                                          (RFC 8260)
     * @param reconfig                          whether both peers support stream resetting
     *                                          (RFC 6525)
     * @param zeroChecksum                      whether both peers support zero checksum
     *                                          (RFC 9653)
     * @param negotiatedMaximumIncomingStreams  the negotiated maximum number of incoming streams
     *                                          (unsigned 16-bit)
     * @param negotiatedMaximumOutgoingStreams  the negotiated maximum number of outgoing streams
     *                                          (unsigned 16-bit)
     */
    public record Capabilities(
            boolean partialReliability,
            boolean messageInterleaving,
            boolean reconfig,
            boolean zeroChecksum,
            int negotiatedMaximumIncomingStreams,
            int negotiatedMaximumOutgoingStreams) implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /**
     * The transmission state of a single outgoing stream, as captured in the snapshot.
     *
     * @param id               the stream id (unsigned 16-bit)
     * @param nextSsn          the next stream sequence number for ordered messages
     *                         (unsigned 16-bit)
     * @param nextUnorderedMid the next message identifier for unordered messages (unsigned 32-bit)
     * @param nextOrderedMid   the next message identifier for ordered messages (unsigned 32-bit)
     * @param priority         the stream priority (unsigned 16-bit)
     */
    public record OutgoingStream(
            int id,
            int nextSsn,
            long nextUnorderedMid,
            long nextOrderedMid,
            int priority) implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /**
     * The transmission (sender) state of the socket, as captured in the snapshot.
     *
     * @param nextTsn                  the next TSN to be used (unsigned 32-bit)
     * @param nextResetReqSn           the next stream reset request sequence number
     *                                 (unsigned 32-bit)
     * @param cwnd                     the congestion window, in bytes (unsigned 32-bit)
     * @param advertisedReceiverWindow the peer's announced receiver window, in bytes
     *                                 (unsigned 32-bit)
     * @param ssthresh                 the slow-start threshold, in bytes (unsigned 32-bit)
     * @param partialBytesAcked        the number of partially acked bytes, used in congestion
     *                                 avoidance (unsigned 32-bit)
     * @param streams                  the per-stream transmission state of the outgoing streams
     */
    public record Transmission(
            long nextTsn,
            long nextResetReqSn,
            long cwnd,
            long advertisedReceiverWindow,
            long ssthresh,
            long partialBytesAcked,
            List<OutgoingStream> streams) implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        /**
         * Defensively copies the stream list to an immutable list.
         */
        public Transmission {
            streams = List.copyOf(streams);
        }
    }

    /**
     * The receive state of a single incoming ordered stream, as captured in the snapshot.
     *
     * @param id      the stream id (unsigned 16-bit)
     * @param nextSsn the next expected stream sequence number (unsigned 32-bit)
     */
    public record OrderedStream(int id, long nextSsn) implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /**
     * The receive state of a single incoming unordered stream, as captured in the snapshot.
     *
     * @param id the stream id (unsigned 16-bit)
     */
    public record UnorderedStream(int id) implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;
    }

    /**
     * The receive state of the socket, as captured in the snapshot.
     *
     * @param seenPacket                      whether at least one packet has been received from
     *                                        the peer
     * @param lastCumulativeAckedTsn          the last cumulative acked TSN (unsigned 32-bit)
     * @param lastAssembledTsn                the last assembled TSN (unsigned 32-bit)
     * @param lastCompletedDeferredResetReqSn the sequence number of the last completed deferred
     *                                        stream reset request (unsigned 32-bit)
     * @param lastCompletedResetReqSn         the sequence number of the last completed stream
     *                                        reset request (unsigned 32-bit)
     * @param orderedStreams                  the per-stream receive state of the incoming ordered
     *                                        streams
     * @param unorderedStreams                the per-stream receive state of the incoming
     *                                        unordered streams
     */
    public record Receive(
            boolean seenPacket,
            long lastCumulativeAckedTsn,
            long lastAssembledTsn,
            long lastCompletedDeferredResetReqSn,
            long lastCompletedResetReqSn,
            List<OrderedStream> orderedStreams,
            List<UnorderedStream> unorderedStreams) implements Serializable {
        @Serial
        private static final long serialVersionUID = 1L;

        /**
         * Defensively copies the stream lists to immutable lists.
         */
        public Receive {
            orderedStreams = List.copyOf(orderedStreams);
            unorderedStreams = List.copyOf(unorderedStreams);
        }
    }
}
