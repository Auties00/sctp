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

package com.github.auties00.sctp.receive;

import com.github.auties00.sctp.association.HandoverReadiness;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.SuspendedAssociation;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.packet.SkippedStream;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.function.Consumer;

/**
 * Handles reassembly of received data when interleaved message sending is not enabled on the
 * association, i.e. when chunks are received as DATA chunks (RFC 9260) and skipped with
 * FORWARD-TSN chunks (RFC 3758).
 *
 * <p>Data is kept per stream, and each stream is separated into an ordered and an unordered part:
 * unordered chunks are reassembled as soon as all their fragments are present, while ordered
 * chunks are additionally delivered strictly in stream sequence number (SSN) order.
 *
 * <p>The stream maps are {@link LinkedHashMap}s for deterministic iteration order.
 */
final class TraditionalReassembly implements ReassemblyStrategy {
    private final LinkedHashMap<StreamId, OrderedStream> ordered;
    private final LinkedHashMap<StreamId, UnorderedStream> unordered;
    private final int maxMessageSize;

    /**
     * Creates empty reassembly streams accepting messages of any size.
     */
    TraditionalReassembly() {
        this(Integer.MAX_VALUE);
    }

    /**
     * Creates empty reassembly streams.
     *
     * @param maxMessageSize the largest message, in bytes, a stream reassembles
     */
    TraditionalReassembly(int maxMessageSize) {
        this.ordered = new LinkedHashMap<>();
        this.unordered = new LinkedHashMap<>();
        this.maxMessageSize = maxMessageSize;
    }

    @Override
    public int add(TransmissionSequenceNumber tsn, DataFragment data, Consumer<Message> onReassembled) {
        var id = data.streamKey().id();
        if (data.streamKey().isOrdered()) {
            return ordered
                    .computeIfAbsent(id, streamId -> new OrderedStream(streamId, maxMessageSize))
                    .add(tsn, data, onReassembled);
        } else {
            return unordered
                    .computeIfAbsent(id, streamId -> new UnorderedStream(streamId, maxMessageSize))
                    .add(tsn, data, onReassembled);
        }
    }

    @Override
    public int handleForwardTsn(TransmissionSequenceNumber newCumulativeAck, List<? extends SkippedStream> skippedStreams,
                                Consumer<Message> onReassembled) {
        var ret = 0;

        for (var stream : unordered.values()) {
            ret += stream.eraseTo(newCumulativeAck, null, onReassembled);
        }

        for (var skippedStream : skippedStreams) {
            if (skippedStream instanceof SkippedStream.ForwardTsn(StreamId streamId, _)) {
                ret += ordered
                        .computeIfAbsent(streamId, id -> new OrderedStream(id, maxMessageSize))
                        .eraseTo(newCumulativeAck, skippedStream, onReassembled);
            }
        }
        return ret;
    }

    @Override
    public int resetStreams(List<StreamId> streams) {
        var releasedBytes = 0;
        for (var entry : ordered.entrySet()) {
            if (streams.isEmpty() || streams.contains(entry.getKey())) {
                releasedBytes += entry.getValue().reset();
            }
        }
        return releasedBytes;
    }

    @Override
    public HandoverReadiness handoverReadiness() {
        var orderedHasUnassembled =
                ordered.values().stream().anyMatch(OrderedStream::hasUnassembledChunks);
        var unorderedHasUnassembled =
                unordered.values().stream().anyMatch(UnorderedStream::hasUnassembledChunks);

        return HandoverReadiness.STREAM_HAS_UNASSEMBLED_CHUNKS
                .and(orderedHasUnassembled || unorderedHasUnassembled);
    }

    @Override
    public List<SuspendedAssociation.OrderedStream> handoverOrderedStreams() {
        var state = new ArrayList<SuspendedAssociation.OrderedStream>();
        ordered.forEach((id, stream) -> stream.addToHandoverState(StreamKey.ordered(id), state));
        return state;
    }

    @Override
    public List<SuspendedAssociation.UnorderedStream> handoverUnorderedStreams() {
        var state = new ArrayList<SuspendedAssociation.UnorderedStream>();
        unordered.forEach((id, stream) -> stream.addToHandoverState(StreamKey.unordered(id), state));
        return state;
    }

    @Override
    public void restoreFromState(SuspendedAssociation state) {
        for (var stream : state.receive().orderedStreams()) {
            ordered.put(new StreamId(stream.id()), OrderedStream.fromState(stream, maxMessageSize));
        }
    }

    /**
     * The key that orders and connects fragments of traditional (DATA chunk) messages: primarily
     * by SSN, secondarily by TSN, both in serial number order.
     *
     * @param ssn the primary sort key; NOTE: is always zero for unordered chunks
     * @param tsn the secondary sort key
     */
    record TraditionalKey(StreamSequenceNumber ssn, TransmissionSequenceNumber tsn) implements ReassemblyKey<TraditionalKey> {
        @Override
        public TraditionalKey next() {
            return new TraditionalKey(ssn, tsn.plus(1));
        }

        @Override
        public int compareTo(TraditionalKey other) {
            var bySsn = ssn.compareTo(other.ssn);
            return bySsn != 0 ? bySsn : tsn.compareTo(other.tsn);
        }
    }

    /**
     * The unordered part of a stream: messages are reassembled (and delivered) as soon as all
     * their fragments have been received, connected by consecutive TSNs.
     */
    static final class UnorderedStream {
        private final StreamId streamId;
        private final IntervalList<TraditionalKey> intervals;

        /**
         * Creates an empty unordered stream.
         *
         * @param streamId       the id of the stream
         * @param maxMessageSize the largest message, in bytes, the stream reassembles
         */
        UnorderedStream(StreamId streamId, int maxMessageSize) {
            this.streamId = streamId;
            this.intervals = new IntervalList<>(maxMessageSize);
        }

        /**
         * Adds a chunk to this stream, delivering any message it completes.
         *
         * @param tsn           the transmission sequence number of the chunk
         * @param data          the received data chunk
         * @param onReassembled called for every message assembled as a result of this operation
         * @return the additional number of bytes queued by this operation; negative if a message
         *         was assembled and delivered
         */
        int add(TransmissionSequenceNumber tsn, DataFragment data, Consumer<Message> onReassembled) {
            if (data.isBeginning() && data.isEnd()) {
                // Fastpath for already assembled chunks.
                onReassembled.accept(new Message(data.streamKey().id(), data.ppid(),
                        data.payloadBuffer()));
                return 0;
            }
            var key = new TraditionalKey(new StreamSequenceNumber(0), tsn);
            var queuedBytes = ReassemblyQueue.charge(data.payloadLength());
            var added = intervals.add(key, data);

            var interval = intervals.popIfComplete(added);
            if (interval != null) {
                var streamId = this.streamId;
                var ppid = interval.ppid;
                var releasedBytes = interval.charge;
                var payload = interval.collectPayload();

                onReassembled.accept(new Message(streamId, ppid,
                        payload));
                return queuedBytes - releasedBytes;
            } else {
                return queuedBytes;
            }
        }

        /**
         * Forgets all chunks up to and including {@code newCumulativeAck}, as requested by a
         * FORWARD-TSN chunk.
         *
         * @param newCumulativeAck the TSN up to which chunks should be forgotten
         * @param skippedStream    unused; may be {@code null}
         * @param onReassembled    unused
         * @return the number of bytes removed from this stream
         */
        int eraseTo(TransmissionSequenceNumber newCumulativeAck, SkippedStream skippedStream,
                    Consumer<Message> onReassembled) {
            return intervals.retain(interval -> interval.start.tsn().compareTo(newCumulativeAck) > 0);
        }

        /**
         * Never called: only ordered streams are reset.
         *
         * @throws IllegalStateException always: reaching this would be a bug in the
         *                               implementation
         */
        int reset() {
            throw new IllegalStateException("unordered streams are never reset");
        }

        /**
         * Returns whether this stream holds chunks that have not yet been assembled into a
         * message.
         *
         * @return true if this stream has unassembled chunks
         */
        boolean hasUnassembledChunks() {
            return !intervals.isEmpty();
        }

        /**
         * Contributes this stream's receive state entry to a handover snapshot, accumulating into
         * a list as the handover records are immutable.
         *
         * @param streamId the key of this stream
         * @param state    the list of entries to append to
         */
        void addToHandoverState(StreamKey streamId,
                                List<SuspendedAssociation.UnorderedStream> state) {
            state.add(new SuspendedAssociation.UnorderedStream(streamId.id().value()));
        }
    }

    /**
     * The ordered part of a stream: messages are reassembled from fragments connected by
     * consecutive TSNs within the same SSN, and delivered strictly in SSN order.
     */
    static final class OrderedStream {
        private final StreamId streamId;
        private IntervalList<TraditionalKey> intervals;
        private StreamSequenceNumber nextSsn;
        private final int maxMessageSize;

        /**
         * Creates an empty ordered stream, expecting SSN zero next.
         *
         * @param streamId       the id of the stream
         * @param maxMessageSize the largest message, in bytes, the stream reassembles
         */
        OrderedStream(StreamId streamId, int maxMessageSize) {
            this.streamId = streamId;
            this.maxMessageSize = maxMessageSize;
            this.intervals = new IntervalList<>(maxMessageSize);
            this.nextSsn = new StreamSequenceNumber(0);
        }

        /**
         * Recreates an ordered stream from a handover snapshot entry. The stored next SSN is
         * truncated to the u16 range.
         *
         * @param state          the snapshot entry to restore from
         * @param maxMessageSize the largest message, in bytes, the stream reassembles
         * @return the restored stream
         */
        static OrderedStream fromState(SuspendedAssociation.OrderedStream state, int maxMessageSize) {
            var stream = new OrderedStream(new StreamId(state.id()), maxMessageSize);
            stream.nextSsn = new StreamSequenceNumber((int) state.nextSsn());
            return stream;
        }

        /**
         * Delivers all messages at the front of this stream that are fully assembled and next in
         * SSN order.
         *
         * @param onReassembled called for every delivered message
         * @return the queue charge of the fragments of the delivered messages
         */
        private int tryToAssembleMessages(Consumer<Message> onReassembled) {
            var assembledBytes = 0;

            Interval<TraditionalKey> interval;
            while ((interval = intervals.popFrontIfCompleteAnd(i -> i.start.ssn().equals(nextSsn)))
                    != null) {
                var streamId = this.streamId;
                var ppid = interval.ppid;
                assembledBytes += interval.charge;
                var payload = interval.collectPayload();

                onReassembled.accept(new Message(streamId, ppid,
                        payload));
                nextSsn = nextSsn.plus(1);
            }

            return assembledBytes;
        }

        /**
         * Adds a chunk to this stream, delivering all messages it makes deliverable.
         *
         * @param tsn           the transmission sequence number of the chunk
         * @param data          the received data chunk
         * @param onReassembled called for every message assembled as a result of this operation
         * @return the additional number of bytes queued by this operation; negative if more bytes
         *         were assembled and delivered than were added
         */
        int add(TransmissionSequenceNumber tsn, DataFragment data, Consumer<Message> onReassembled) {
            if (!data.ssn().equals(nextSsn) && !data.ssn().isGreaterThan(nextSsn)) {
                // Already delivered, skipped, or ambiguously too far ahead: keeping only SSNs
                // within half of the sequence space from the next one keeps the serial number
                // order of the queued keys total.
                return 0;
            }

            if (data.ssn().equals(nextSsn) && data.isBeginning() && data.isEnd()) {
                // Fastpath for already assembled chunks.
                onReassembled.accept(new Message(streamId, data.ppid(),
                        data.payloadBuffer()));
                nextSsn = nextSsn.plus(1);
                var assembled = tryToAssembleMessages(onReassembled);
                return -assembled;
            }

            var key = new TraditionalKey(data.ssn(), tsn);
            var queuedBytes = ReassemblyQueue.charge(data.payloadLength());
            intervals.add(key, data);
            var assembled = tryToAssembleMessages(onReassembled);
            return queuedBytes - assembled;
        }

        /**
         * Forgets all chunks up to and including the skipped SSN, as requested by a FORWARD-TSN
         * chunk, delivering any messages that skipping ahead makes deliverable.
         *
         * @param newCumulativeAck unused; ordered streams erase by SSN
         * @param skippedStream    the skipped stream entry for this stream, or {@code null}
         * @param onReassembled    called for every message assembled as a result of this
         *                         operation
         * @return the number of bytes removed from this stream, including delivered ones
         */
        int eraseTo(TransmissionSequenceNumber newCumulativeAck, SkippedStream skippedStream,
                    Consumer<Message> onReassembled) {
            if (skippedStream instanceof SkippedStream.ForwardTsn(_, StreamSequenceNumber ssn)) {
                var removedBytes = intervals.retain(interval -> interval.start.ssn().compareTo(ssn) > 0);

                if (ssn.compareTo(nextSsn) >= 0) {
                    nextSsn = ssn.plus(1);
                }
                removedBytes += tryToAssembleMessages(onReassembled);
                return removedBytes;
            }
            return 0;
        }

        /**
         * Resets this stream to expect SSN zero next, discarding all unassembled chunks.
         *
         * @return the queue charge of the discarded chunks
         */
        int reset() {
            var releasedBytes = intervals.totalCharge();
            nextSsn = new StreamSequenceNumber(0);
            intervals = new IntervalList<>(maxMessageSize);
            return releasedBytes;
        }

        /**
         * Returns whether this stream holds chunks that have not yet been assembled into a
         * message.
         *
         * @return true if this stream has unassembled chunks
         */
        boolean hasUnassembledChunks() {
            return !intervals.isEmpty();
        }

        /**
         * Contributes this stream's receive state entry to a handover snapshot, accumulating into
         * a list as the handover records are immutable.
         *
         * @param streamId the key of this stream
         * @param state    the list of entries to append to
         */
        void addToHandoverState(StreamKey streamId,
                                List<SuspendedAssociation.OrderedStream> state) {
            state.add(new SuspendedAssociation.OrderedStream(streamId.id().value(), nextSsn.value()));
        }
    }
}
