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

package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.StreamId;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/**
 * Keeps track of all active streams and decides which stream that the next data chunk can be sent
 * from, based on the scheduler and stream priorities (if any).
 */
final class StreamScheduler {
    private final int maxPayloadBytes;
    private StreamId currentStream; // nullable
    private long systemVirtualTime;
    private final List<ActiveStream> activeStreams;

    StreamScheduler(int maxPayloadBytes) {
        this.maxPayloadBytes = maxPayloadBytes;
        this.currentStream = null;
        this.systemVirtualTime = 0;
        this.activeStreams = new ArrayList<>();
    }

    /**
     * Updates the remaining number of bytes in the next following message in a stream. Weighted
     * fair queuing is used when message interleaving (RFC 8260) is enabled, with the stream's
     * priority as its weight; otherwise streams are scheduled round-robin on message boundaries
     * and the priority is ignored.
     *
     * @param streamId       the stream to update
     * @param bytesRemaining the remaining number of bytes in the stream's next message; zero
     *                       deactivates the stream
     * @param priority       the stream's priority (unsigned 16-bit range); only used when
     *                       {@code useWfq} is true
     * @param useWfq         true for weighted fair queuing per fragment (message interleaving),
     *                       false for round-robin scheduling on message boundaries
     */
    void setBytesRemaining(StreamId streamId, int bytesRemaining, int priority, boolean useWfq) {
        if (bytesRemaining == 0) {
            removeStream(streamId);
            return;
        }

        var activeStream = findStream(streamId);
        if (activeStream == null) {
            activeStream = new ActiveStream(streamId, systemVirtualTime);
            activeStreams.add(activeStream);
        }
        activeStream.parameters = useWfq
                ? new SchedulingParameters.WeightedFairQueuing(priority)
                : SchedulingParameters.ROUND_ROBIN;
        activeStream.bytesRemaining = bytesRemaining;
        activeStream.scheduleNextChunk(Math.min(activeStream.bytesRemaining, maxPayloadBytes));
    }

    /**
     * Given space for {@code maxSize} bytes, returns which stream that data should be produced
     * from, and how many bytes to produce from that stream.
     *
     * <p>After having called this, {@link #setBytesRemaining(StreamId, int, int, boolean)} can be
     * set to reject the proposal, or {@link #accept(StreamId, int)} should be called with the
     * returned stream and size to accept it.
     *
     * @param maxSize the available space, in bytes
     * @return the stream to produce from and the number of bytes to produce, or null if there is
     *         no active stream
     */
    Candidate peek(int maxSize) {
        var activeStream = currentStream != null ? findStream(currentStream) : null;
        if (activeStream == null) {
            for (var stream : activeStreams) {
                if (activeStream == null || stream.compareTo(activeStream) < 0) {
                    activeStream = stream;
                }
            }
        }
        if (activeStream == null) {
            return null;
        }

        return new Candidate(activeStream.streamId, Math.min(activeStream.bytesRemaining, maxSize));
    }

    /**
     * Like {@link #peek(int)}, but only proposes a stream that {@code eligible} accepts: the
     * current stream if it is eligible, otherwise the eligible stream that is next in scheduling
     * order. The other streams keep their scheduling state and are proposed again once they are
     * eligible.
     *
     * @param maxSize  the available space, in bytes
     * @param eligible accepts the streams that may produce now
     * @return the stream to produce from and the number of bytes to produce, or null if no active
     *         stream is eligible
     */
    Candidate peek(int maxSize, Predicate<StreamId> eligible) {
        var activeStream = currentStream != null ? findStream(currentStream) : null;
        if (activeStream != null && !eligible.test(activeStream.streamId)) {
            activeStream = null;
        }
        if (activeStream == null) {
            for (var stream : activeStreams) {
                if ((activeStream == null || stream.compareTo(activeStream) < 0)
                        && eligible.test(stream.streamId)) {
                    activeStream = stream;
                }
            }
        }
        if (activeStream == null) {
            return null;
        }

        return new Candidate(activeStream.streamId, Math.min(activeStream.bytesRemaining, maxSize));
    }

    /**
     * After having called {@link #peek(int)}, accept to produce from the returned stream.
     *
     * <p>This must be called after having called {@link #peek(int)}, which guarantees that
     * {@code streamId} and {@code bytes} are valid.
     *
     * @param streamId the stream returned by {@link #peek(int)}
     * @param bytes    the number of bytes returned by {@link #peek(int)}
     */
    void accept(StreamId streamId, int bytes) {
        var activeStream = findStream(streamId);
        if (activeStream == null) {
            throw new IllegalStateException("accept called on untracked stream_id");
        }
        currentStream = streamId;

        systemVirtualTime = activeStream.consumeBytes(bytes, maxPayloadBytes);

        if (activeStream.bytesRemaining == 0) {
            // Consumed entire message: reschedule.
            removeStream(streamId);
        } else {
            if (activeStream.parameters instanceof SchedulingParameters.WeightedFairQueuing) {
                // For non-interleaved streams, avoid rescheduling while still sending a message as
                // it needs to be sent in full. For interleaved messaging, reschedule for every
                // I-DATA chunk sent.
                currentStream = null;
            }
        }
    }

    private void removeStream(StreamId streamId) {
        for (var pos = 0; pos < activeStreams.size(); pos++) {
            if (activeStreams.get(pos).streamId.equals(streamId)) {
                // Swap-remove: overwrite with the last element, then remove the last.
                var last = activeStreams.size() - 1;
                activeStreams.set(pos, activeStreams.get(last));
                activeStreams.remove(last);
                break;
            }
        }
        if (streamId.equals(currentStream)) {
            currentStream = null;
        }
        if (activeStreams.isEmpty()) {
            systemVirtualTime = 0;
        }
    }

    private ActiveStream findStream(StreamId streamId) {
        for (var stream : activeStreams) {
            if (stream.streamId.equals(streamId)) {
                return stream;
            }
        }
        return null;
    }

    /**
     * The proposal returned by {@link #peek(int)}: which stream that data should be produced from,
     * and how many bytes to produce from that stream.
     *
     * @param streamId the stream to produce from
     * @param bytes    the number of bytes to produce
     */
    record Candidate(StreamId streamId, int bytes) {
    }

    private sealed interface SchedulingParameters {
        /**
         * Round-robin parameters are stateless, so a single shared instance suffices.
         */
        RoundRobin ROUND_ROBIN = new RoundRobin();

        record RoundRobin() implements SchedulingParameters {
        }

        record WeightedFairQueuing(int weight) implements SchedulingParameters {
        }
    }

    private static final class ActiveStream implements Comparable<ActiveStream> {
        final StreamId streamId;
        SchedulingParameters parameters;
        /**
         * The virtual time at which the stream started its current chunk.
         */
        long virtualStartTime;
        /**
         * The projected virtual time at which the current chunk will finish.
         */
        long virtualFinishTime;
        int bytesRemaining;

        ActiveStream(StreamId streamId, long systemVirtualTime) {
            this.streamId = streamId;
            this.parameters = SchedulingParameters.ROUND_ROBIN;
            this.virtualStartTime = systemVirtualTime;
            this.virtualFinishTime = 0;
            this.bytesRemaining = 0;
        }

        @Override
        public int compareTo(ActiveStream other) {
            // The virtual times are unsigned 64-bit values: compare unsigned.
            var cmp = Long.compareUnsigned(virtualFinishTime, other.virtualFinishTime);
            if (cmp != 0) {
                return cmp;
            }
            return streamId.compareTo(other.streamId);
        }

        /**
         * Calculates the virtual time cost of sending {@code bytes} given the stream's weight.
         */
        long calculateVt(int bytes) {
            var increment = switch (parameters) {
                case SchedulingParameters.WeightedFairQueuing(int weight) ->
                        (bytes * 1_000_000L) / Math.max(weight, 1);
                case SchedulingParameters.RoundRobin() -> 1L;
            };
            return virtualStartTime + increment;
        }

        /**
         * Projects the virtual finish time for the next expected chunk of data.
         */
        void scheduleNextChunk(int payloadSize) {
            virtualFinishTime = calculateVt(payloadSize);
        }

        /**
         * Consumes the actual number of bytes sent, returns the exact virtual time for that
         * payload, and schedules the next chunk if there is data remaining.
         */
        long consumeBytes(int bytes, int maxPayloadBytes) {
            var newCurrentVt = calculateVt(bytes);

            // Saturating subtraction.
            bytesRemaining = bytesRemaining >= bytes ? bytesRemaining - bytes : 0;
            virtualStartTime = newCurrentVt;

            if (bytesRemaining > 0) {
                scheduleNextChunk(Math.min(bytesRemaining, maxPayloadBytes));
            }

            return newCurrentVt;
        }
    }
}
