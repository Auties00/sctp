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
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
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
 * Implementation of {@link ReassemblyStrategy} for message interleaving (RFC 8260 I-DATA), where
 * every message fragment is identified by its message identifier (MID) and fragment sequence
 * number (FSN), and fragments of different messages may arrive interleaved.
 */
final class InterleavedReassembly implements ReassemblyStrategy {
    /**
     * The state of the ordered halves of the incoming streams, keyed by stream id.
     */
    private final LinkedHashMap<StreamId, OrderedStream> ordered = new LinkedHashMap<>();

    /**
     * The state of the unordered halves of the incoming streams, keyed by stream id.
     */
    private final LinkedHashMap<StreamId, UnorderedStream> unordered = new LinkedHashMap<>();

    /**
     * The largest message, in bytes, a stream reassembles.
     */
    private final int maxMessageSize;

    /**
     * Creates empty reassembly streams accepting messages of any size.
     */
    InterleavedReassembly() {
        this(Integer.MAX_VALUE);
    }

    /**
     * Creates empty reassembly streams.
     *
     * @param maxMessageSize the largest message, in bytes, a stream reassembles
     */
    InterleavedReassembly(int maxMessageSize) {
        this.maxMessageSize = maxMessageSize;
    }

    @Override
    public int add(TransmissionSequenceNumber tsn, DataFragment data, Consumer<Message> onReassembled) {
        if (data.streamKey().isOrdered()) {
            return ordered
                    .computeIfAbsent(data.streamKey().id(),
                            streamId -> new OrderedStream(streamId, new MessageId(0)))
                    .add(data, onReassembled);
        } else {
            return unordered
                    .computeIfAbsent(data.streamKey().id(), UnorderedStream::new)
                    .add(data, onReassembled);
        }
    }

    @Override
    public int handleForwardTsn(TransmissionSequenceNumber newCumulativeAck, List<? extends SkippedStream> skippedStreams,
                                Consumer<Message> onReassembled) {
        var releasedBytes = 0;
        for (var skippedStream : skippedStreams) {
            if (skippedStream instanceof SkippedStream.IForwardTsn(StreamKey streamKey, MessageId mid)) {
                if (streamKey.isOrdered()) {
                    var stream = ordered.computeIfAbsent(streamKey.id(),
                            streamId -> new OrderedStream(streamId, new MessageId(0)));

                    releasedBytes += stream.intervals
                            .retain(interval -> interval.start.mid().compareTo(mid) > 0);

                    if (stream.nextMid.compareTo(mid) <= 0) {
                        stream.nextMid = mid.plus(1);
                    }

                    // Try to assemble messages after the jump
                    releasedBytes += stream.tryAssembleNext(onReassembled);
                } else {
                    var stream = unordered.computeIfAbsent(streamKey.id(), UnorderedStream::new);

                    releasedBytes += stream.intervals
                            .retain(interval -> interval.start.mid().compareTo(mid) > 0);
                }
            }
        }
        return releasedBytes;
    }

    @Override
    public int resetStreams(List<StreamId> streams) {
        var releasedBytes = 0;
        if (streams.isEmpty()) {
            for (var stream : ordered.values()) {
                releasedBytes += stream.reset();
            }
        } else {
            for (var streamId : streams) {
                var stream = ordered.get(streamId);
                if (stream != null) {
                    releasedBytes += stream.reset();
                }
            }
        }
        // Unordered streams don't need reset as they don't block on MID.
        return releasedBytes;
    }

    @Override
    public HandoverReadiness handoverReadiness() {
        var hasOrderedChunks = ordered.values().stream()
                .anyMatch(stream -> !stream.intervals.isEmpty());
        var hasUnorderedChunks = unordered.values().stream()
                .anyMatch(stream -> !stream.intervals.isEmpty());

        return HandoverReadiness.STREAM_HAS_UNASSEMBLED_CHUNKS
                .and(hasOrderedChunks | hasUnorderedChunks);
    }

    @Override
    public List<SuspendedAssociation.OrderedStream> handoverOrderedStreams() {
        var streams = new ArrayList<SuspendedAssociation.OrderedStream>();
        for (var entry : ordered.entrySet()) {
            streams.add(new SuspendedAssociation.OrderedStream(
                    entry.getKey().value(),
                    Integer.toUnsignedLong(entry.getValue().nextMid.value())));
        }
        return streams;
    }

    @Override
    public List<SuspendedAssociation.UnorderedStream> handoverUnorderedStreams() {
        var streams = new ArrayList<SuspendedAssociation.UnorderedStream>();
        for (var streamId : unordered.keySet()) {
            // We only track existence if needed, but handover struct currently only has ID for
            // unordered
            streams.add(new SuspendedAssociation.UnorderedStream(streamId.value()));
        }
        return streams;
    }

    @Override
    public void restoreFromState(SuspendedAssociation state) {
        for (var stream : state.receive().orderedStreams()) {
            var streamId = new StreamId(stream.id());
            ordered.put(streamId, new OrderedStream(streamId, new MessageId((int) stream.nextSsn())));
        }
        for (var stream : state.receive().unorderedStreams()) {
            var streamId = new StreamId(stream.id());
            unordered.put(streamId, new UnorderedStream(streamId));
        }
    }

    /**
     * The reassembly key of an interleaved fragment, ordered by MID (primary sort key) then FSN
     * (secondary sort key), both in serial number order.
     *
     * @param mid the message identifier; the primary sort key
     * @param fsn the fragment sequence number; the secondary sort key
     */
    record InterleavedKey(MessageId mid, FragmentSequenceNumber fsn) implements ReassemblyKey<InterleavedKey> {
        @Override
        public InterleavedKey next() {
            return new InterleavedKey(mid, fsn.plus(1));
        }

        /**
         * Compares this key with {@code other}: by MID first, then by FSN, both in serial number
         * order.
         *
         * @param other the key to compare with
         * @return a negative value, zero or a positive value if this key is less than, equal to
         *         or greater than {@code other}
         */
        @Override
        public int compareTo(InterleavedKey other) {
            var midComparison = mid.compareTo(other.mid);
            if (midComparison != 0) {
                return midComparison;
            }
            return fsn.compareTo(other.fsn);
        }
    }

    /**
     * The reassembly key of a fragment of an unordered stream, ordered by MID then FSN as plain
     * unsigned integers.
     *
     * <p>Unordered streams have no delivery window: they accept fragments of any MID, so their
     * live keys are not confined to half of the sequence space, where serial number order is
     * transitive. Two MIDs exactly 2^31 apart would each compare greater than the other, which
     * corrupts the sorted map of the {@link IntervalList}. The MID of an unordered message only
     * groups its fragments, and the relative order of different messages is irrelevant, so the
     * plain integer order, which is total, is used instead.
     *
     * @param mid the message identifier; the primary sort key
     * @param fsn the fragment sequence number; the secondary sort key
     */
    record UnorderedInterleavedKey(MessageId mid, FragmentSequenceNumber fsn)
            implements ReassemblyKey<UnorderedInterleavedKey> {
        @Override
        public UnorderedInterleavedKey next() {
            return new UnorderedInterleavedKey(mid, fsn.plus(1));
        }

        /**
         * Compares this key with {@code other}: by MID first, then by FSN, both as unsigned
         * integers.
         *
         * @param other the key to compare with
         * @return a negative value, zero or a positive value if this key is less than, equal to
         *         or greater than {@code other}
         */
        @Override
        public int compareTo(UnorderedInterleavedKey other) {
            var midComparison = Integer.compareUnsigned(mid.value(), other.mid.value());
            if (midComparison != 0) {
                return midComparison;
            }
            return Integer.compareUnsigned(fsn.value(), other.fsn.value());
        }
    }

    /**
     * The state of the ordered half of an incoming stream, whose messages must be delivered in
     * MID order.
     */
    private final class OrderedStream {
        private final StreamId streamId;
        private IntervalList<InterleavedKey> intervals;
        private MessageId nextMid;

        private OrderedStream(StreamId streamId, MessageId nextMid) {
            this.streamId = streamId;
            this.intervals = new IntervalList<>(maxMessageSize);
            this.nextMid = nextMid;
        }

        /**
         * Resets this stream to expect MID zero next, discarding all unassembled fragments.
         *
         * @return the queue charge of the discarded fragments
         */
        private int reset() {
            var releasedBytes = intervals.totalCharge();
            nextMid = new MessageId(0);
            intervals = new IntervalList<>(maxMessageSize);
            return releasedBytes;
        }

        /**
         * Delivers every complete message at the front of the interval list whose MID is the next
         * expected one.
         *
         * @param onReassembled called for every assembled message
         * @return the queue charge of the fragments of the assembled messages
         */
        private int tryAssembleNext(Consumer<Message> onReassembled) {
            var assembledBytes = 0;

            Interval<InterleavedKey> interval;
            while ((interval = intervals
                    .popFrontIfCompleteAnd(i -> i.start.mid().equals(nextMid))) != null) {
                var ppid = interval.ppid;
                assembledBytes += interval.charge;
                var payload = interval.collectPayload();

                onReassembled.accept(new Message(streamId, ppid,
                        payload));
                nextMid = nextMid.plus(1);
            }

            return assembledBytes;
        }

        /**
         * Adds a fragment to this stream, delivering any message that thereby becomes
         * deliverable.
         *
         * @param data          the received fragment
         * @param onReassembled called for every assembled message
         * @return the additional number of bytes queued by this operation; negative if messages
         *         were assembled and delivered
         */
        private int add(DataFragment data, Consumer<Message> onReassembled) {
            if (!data.mid().equals(nextMid) && !data.mid().isGreaterThan(nextMid)) {
                // Already delivered, skipped, or ambiguously too far ahead: keeping only MIDs
                // within half of the sequence space from the next one keeps the serial number
                // order of the queued keys total.
                return 0;
            }

            if (data.mid().equals(nextMid) && data.isBeginning() && data.isEnd()) {
                // Fastpath for already assembled chunks.
                onReassembled.accept(new Message(streamId, data.ppid(),
                        data.payloadBuffer()));
                nextMid = nextMid.plus(1);
                var assembled = tryAssembleNext(onReassembled);
                return -assembled;
            }

            var key = new InterleavedKey(data.mid(), data.fsn());
            var queuedBytes = ReassemblyQueue.charge(data.payloadLength());
            intervals.add(key, data);
            var assembled = tryAssembleNext(onReassembled);
            return queuedBytes - assembled;
        }
    }

    /**
     * The state of the unordered half of an incoming stream, whose messages are delivered as soon
     * as they are complete.
     */
    private final class UnorderedStream {
        private final StreamId streamId;
        private final IntervalList<UnorderedInterleavedKey> intervals;

        private UnorderedStream(StreamId streamId) {
            this.streamId = streamId;
            this.intervals = new IntervalList<>(maxMessageSize);
        }

        /**
         * Adds a fragment to this stream, delivering the containing message if it thereby becomes
         * complete.
         *
         * @param data          the received fragment
         * @param onReassembled called for every assembled message
         * @return the additional number of bytes queued by this operation
         */
        private int add(DataFragment data, Consumer<Message> onReassembled) {
            if (data.isBeginning() && data.isEnd()) {
                // Fast path: reassemble directly.
                onReassembled.accept(new Message(data.streamKey().id(), data.ppid(),
                        data.payloadBuffer()));
                return 0;
            }

            var key = new UnorderedInterleavedKey(data.mid(), data.fsn());
            var queuedBytes = ReassemblyQueue.charge(data.payloadLength());
            var added = intervals.add(key, data);

            var interval = intervals.popIfComplete(added);
            if (interval != null) {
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
    }
}
