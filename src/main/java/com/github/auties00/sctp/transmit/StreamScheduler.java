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

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Keeps track of all active streams and decides which stream that the next data chunk can be sent
 * from, based on the scheduler and stream priorities (if any).
 *
 * <p>Every operation costs logarithmic time in the number of active streams: the active streams
 * are kept in scheduling order in a treap (a binary search tree balanced by random node
 * priorities) that also keeps, per subtree, the smallest admission cost of its streams, so the
 * first stream that may start a message under {@link #peek(int, long)} is found by one descent.
 * The socket produces every chunk under its lock, so a scan of the active streams per chunk would
 * stall the association's packet processing once thousands of streams hold queued data.
 */
final class StreamScheduler {
    private final int maxPayloadBytes;
    private ActiveStream currentStream; // nullable
    /**
     * The byte count of the last proposal of {@link #peekStream(int, long)}.
     */
    private int peekedBytes;
    private long systemVirtualTime;
    private final Map<StreamId, ActiveStream> activeStreams;
    /**
     * The streams whose next message has produced a fragment but not its ending fragment, as set
     * by {@link #setStarted(StreamId, boolean)}; kept for inactive streams too, so a stream that
     * is reactivated keeps its state.
     */
    private final Set<StreamId> startedStreams;
    /**
     * The root of the treap of the active streams in scheduling order, or {@code null} when none
     * is active.
     */
    private ActiveStream root;
    /**
     * The state of the xorshift generator that draws the treap priorities.
     */
    private int seed;
    /**
     * The treap nodes visited since creation, for tests that bound the cost of scheduling.
     */
    private long steps;

    StreamScheduler(int maxPayloadBytes) {
        this.maxPayloadBytes = maxPayloadBytes;
        this.currentStream = null;
        this.systemVirtualTime = 0;
        this.activeStreams = new HashMap<>();
        this.startedStreams = new HashSet<>();
        this.root = null;
        this.seed = 0x2545F491;
    }

    /**
     * Updates the remaining number of bytes in the next following message in a stream. Streams
     * are scheduled by weighted fair queuing (RFC 8260) with the stream's priority as its weight:
     * per fragment when message interleaving is enabled, and on message boundaries otherwise, a
     * started message being sent in full before another stream is proposed.
     *
     * @param streamId       the stream to update
     * @param bytesRemaining the remaining number of bytes in the stream's next message; zero
     *                       deactivates the stream
     * @param priority       the stream's priority (unsigned 16-bit range), its scheduling weight
     * @param interleaved    true to schedule per fragment (message interleaving), false to
     *                       schedule on message boundaries
     */
    void setBytesRemaining(StreamId streamId, int bytesRemaining, int priority, boolean interleaved) {
        if (bytesRemaining == 0) {
            removeStream(streamId);
            return;
        }

        var activeStream = activeStreams.get(streamId);
        if (activeStream == null) {
            activeStream = new ActiveStream(streamId, systemVirtualTime, nextPriority());
            activeStream.started = startedStreams.contains(streamId);
            activeStreams.put(streamId, activeStream);
        } else {
            root = remove(root, activeStream);
        }
        activeStream.weight = priority;
        activeStream.interleaved = interleaved;
        activeStream.bytesRemaining = bytesRemaining;
        activeStream.scheduleNextChunk(Math.min(activeStream.bytesRemaining, maxPayloadBytes));
        root = insert(root, activeStream);
    }

    /**
     * Records whether the next message of a stream is started: it has produced a fragment but not
     * its ending fragment. A started stream may always be proposed by {@link #peek(int, long)}.
     *
     * @param streamId the stream whose next message started or stopped being started
     * @param started  whether the message is started
     */
    void setStarted(StreamId streamId, boolean started) {
        var changed = started ? startedStreams.add(streamId) : startedStreams.remove(streamId);
        if (!changed) {
            return;
        }
        var activeStream = activeStreams.get(streamId);
        if (activeStream != null) {
            root = remove(root, activeStream);
            activeStream.started = started;
            root = insert(root, activeStream);
        }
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
        return peek(maxSize, Long.MAX_VALUE);
    }

    /**
     * Like {@link #peek(int)}, but only proposes a stream that is started (see
     * {@link #setStarted(StreamId, boolean)}) or whose next message has at most
     * {@code newMessageAllowance} bytes remaining: the current stream if it is eligible, otherwise
     * the eligible stream that is next in scheduling order. The other streams keep their
     * scheduling state and are proposed again once they are eligible.
     *
     * @param maxSize             the available space, in bytes
     * @param newMessageAllowance the most remaining bytes, as last set by
     *                            {@link #setBytesRemaining(StreamId, int, int, boolean)}, a stream
     *                            that is not started may have to be proposed;
     *                            {@link Long#MAX_VALUE} makes every stream eligible
     * @return the stream to produce from and the number of bytes to produce, or null if no active
     *         stream is eligible
     */
    Candidate peek(int maxSize, long newMessageAllowance) {
        var streamId = peekStream(maxSize, newMessageAllowance);
        return streamId == null ? null : new Candidate(streamId, peekedBytes);
    }

    /**
     * Proposes a stream as {@link #peek(int, long)} does, without an object for the proposal: the
     * form the send queue calls for every fragment it produces.
     *
     * @param maxSize             the available space, in bytes
     * @param newMessageAllowance as for {@link #peek(int, long)}
     * @return the stream to produce from, whose byte count {@link #peekedBytes()} returns, or null
     *         if no active stream is eligible
     */
    StreamId peekStream(int maxSize, long newMessageAllowance) {
        var activeStream = currentStream;
        if (activeStream == null || activeStream.admissionCost() > newMessageAllowance) {
            activeStream = first(newMessageAllowance);
        }
        if (activeStream == null) {
            return null;
        }
        peekedBytes = Math.min(activeStream.bytesRemaining, maxSize);
        return activeStream.streamId;
    }

    /**
     * Returns the number of bytes to produce from the stream the last
     * {@link #peekStream(int, long)} proposed.
     *
     * @return the byte count of the last proposal
     */
    int peekedBytes() {
        return peekedBytes;
    }

    /**
     * Returns whether any stream is active.
     *
     * @return true if a call to {@link #peek(int)} would propose a stream
     */
    boolean hasActiveStreams() {
        return root != null;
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
        var activeStream = activeStreams.get(streamId);
        if (activeStream == null) {
            throw new IllegalStateException("accept called on untracked stream_id");
        }
        currentStream = activeStream;

        root = remove(root, activeStream);
        systemVirtualTime = activeStream.consumeBytes(bytes, maxPayloadBytes);

        if (activeStream.bytesRemaining == 0) {
            // Consumed entire message: reschedule.
            activeStreams.remove(streamId);
            currentStream = null;
            if (activeStreams.isEmpty()) {
                systemVirtualTime = 0;
            }
        } else {
            root = insert(root, activeStream);
            if (activeStream.interleaved) {
                // For non-interleaved streams, avoid rescheduling while still sending a message as
                // it needs to be sent in full. For interleaved messaging, reschedule for every
                // I-DATA chunk sent.
                currentStream = null;
            }
        }
    }

    /**
     * Returns the treap nodes the scheduler has visited since it was created.
     *
     * @return the number of visited nodes
     */
    long steps() {
        return steps;
    }

    private void removeStream(StreamId streamId) {
        var activeStream = activeStreams.remove(streamId);
        if (activeStream != null) {
            root = remove(root, activeStream);
            if (activeStream == currentStream) {
                currentStream = null;
            }
        }
        if (activeStreams.isEmpty()) {
            systemVirtualTime = 0;
        }
    }

    private int nextPriority() {
        var x = seed;
        x ^= x << 13;
        x ^= x >>> 17;
        x ^= x << 5;
        seed = x;
        return x;
    }

    /**
     * Returns the first stream in scheduling order whose admission cost is at most
     * {@code allowance}, or null if there is none.
     */
    private ActiveStream first(long allowance) {
        var node = root;
        if (node == null || node.minAdmissionCost > allowance) {
            return null;
        }
        while (true) {
            steps++;
            if (node.left != null && node.left.minAdmissionCost <= allowance) {
                node = node.left;
            } else if (node.admissionCost() <= allowance) {
                return node;
            } else {
                // The subtree reaches the allowance and neither the left subtree nor the node
                // does, so the right subtree does.
                node = node.right;
            }
        }
    }

    /**
     * Inserts {@code node}, which is not in the tree, into the treap rooted at {@code tree}, and
     * returns the new root.
     */
    private ActiveStream insert(ActiveStream tree, ActiveStream node) {
        if (tree == null) {
            node.left = null;
            node.right = null;
            node.update();
            return node;
        }
        steps++;
        if (node.compareTo(tree) < 0) {
            tree.left = insert(tree.left, node);
            if (tree.left.priority > tree.priority) {
                return rotateRight(tree);
            }
        } else {
            tree.right = insert(tree.right, node);
            if (tree.right.priority > tree.priority) {
                return rotateLeft(tree);
            }
        }
        tree.update();
        return tree;
    }

    /**
     * Removes {@code node}, which is in the tree with its current scheduling key, from the treap
     * rooted at {@code tree}, and returns the new root.
     */
    private ActiveStream remove(ActiveStream tree, ActiveStream node) {
        steps++;
        if (tree == node) {
            var merged = merge(tree.left, tree.right);
            tree.left = null;
            tree.right = null;
            return merged;
        }
        if (node.compareTo(tree) < 0) {
            tree.left = remove(tree.left, node);
        } else {
            tree.right = remove(tree.right, node);
        }
        tree.update();
        return tree;
    }

    /**
     * Merges two treaps, every stream of {@code smaller} preceding every stream of
     * {@code larger}, and returns the root of the result.
     */
    private ActiveStream merge(ActiveStream smaller, ActiveStream larger) {
        if (smaller == null) {
            return larger;
        }
        if (larger == null) {
            return smaller;
        }
        steps++;
        if (smaller.priority > larger.priority) {
            smaller.right = merge(smaller.right, larger);
            smaller.update();
            return smaller;
        }
        larger.left = merge(smaller, larger.left);
        larger.update();
        return larger;
    }

    private static ActiveStream rotateRight(ActiveStream tree) {
        var pivot = tree.left;
        tree.left = pivot.right;
        tree.update();
        pivot.right = tree;
        pivot.update();
        return pivot;
    }

    private static ActiveStream rotateLeft(ActiveStream tree) {
        var pivot = tree.right;
        tree.right = pivot.left;
        tree.update();
        pivot.left = tree;
        pivot.update();
        return pivot;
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

    private static final class ActiveStream implements Comparable<ActiveStream> {
        /**
         * The virtual time a chunk of a stream of weight 1 costs without message interleaving;
         * a power of two large enough that the cost at the largest weight, 65535, stays above 1.
         */
        static final long NON_INTERLEAVED_CHUNK_COST = 1L << 32;

        final StreamId streamId;
        /**
         * The treap priority: a node's is at least its children's.
         */
        final int priority;
        ActiveStream left;
        ActiveStream right;
        /**
         * The smallest admission cost in the subtree rooted at this node.
         */
        long minAdmissionCost;
        /**
         * Whether the stream's next message is started, which makes it always eligible.
         */
        boolean started;
        /**
         * The stream's weight, its priority.
         */
        int weight;
        /**
         * Whether the stream is scheduled per fragment (message interleaving) rather than on
         * message boundaries.
         */
        boolean interleaved;
        /**
         * The virtual time at which the stream started its current chunk.
         */
        long virtualStartTime;
        /**
         * The projected virtual time at which the current chunk will finish.
         */
        long virtualFinishTime;
        int bytesRemaining;

        ActiveStream(StreamId streamId, long systemVirtualTime, int priority) {
            this.streamId = streamId;
            this.priority = priority;
            this.virtualStartTime = systemVirtualTime;
            this.virtualFinishTime = 0;
            this.bytesRemaining = 0;
        }

        /**
         * Returns the cost {@link #peek(int, long)} compares with its allowance: the lowest value
         * for a started stream, which is always eligible, and the remaining bytes of the next
         * message otherwise.
         */
        long admissionCost() {
            return started ? Long.MIN_VALUE : bytesRemaining;
        }

        /**
         * Recomputes {@link #minAdmissionCost} from the node and its children.
         */
        void update() {
            var min = admissionCost();
            if (left != null && left.minAdmissionCost < min) {
                min = left.minAdmissionCost;
            }
            if (right != null && right.minAdmissionCost < min) {
                min = right.minAdmissionCost;
            }
            minAdmissionCost = min;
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
         * Calculates the virtual time cost of sending {@code bytes} given the stream's weight: in
         * proportion to the bytes when interleaved, and one fixed cost per chunk otherwise, so
         * streams of equal weight are scheduled round-robin whatever the sizes of their
         * messages. The virtual time saturates at {@link Long#MAX_VALUE} instead of wrapping to
         * a negative value, which would schedule the stream ahead of every other one.
         */
        long calculateVt(int bytes) {
            var units = interleaved ? bytes * 1_000_000L : NON_INTERLEAVED_CHUNK_COST;
            var vt = virtualStartTime + units / Math.max(weight, 1);
            return vt < virtualStartTime ? Long.MAX_VALUE : vt; // saturating add of non-negatives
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
