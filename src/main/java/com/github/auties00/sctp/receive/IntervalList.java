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

import com.github.auties00.sctp.packet.DataFragment;

import java.util.List;
import java.util.TreeMap;
import java.util.function.Predicate;

/**
 * A list of non-overlapping, non-adjacent sorted intervals of received chunks.
 *
 * <p>The intervals are kept in a map keyed by their start, so adding a chunk anywhere and taking
 * the first interval cost logarithmic time: a peer may leave tens of thousands of incomplete
 * intervals within the accepted TSN window, and a sorted list would shift all of them on every
 * insertion and every removal of its head. The keys must compare in a total order: serial number
 * order is one only while the live keys stay within half of the sequence space, so a list whose
 * keys are not confined to such a window uses a key with a plain integer order.
 *
 * @param <K> the key type defining ordering and adjacency of fragments
 */
final class IntervalList<K extends ReassemblyKey<K>> {
    /**
     * The intervals, keyed by {@link Interval#start}.
     */
    private final TreeMap<K, Interval<K>> intervals = new TreeMap<>();

    /**
     * The largest message, in bytes, an interval may grow to.
     */
    private final int maxMessageSize;

    /**
     * Creates an empty list.
     *
     * @param maxMessageSize the largest message, in bytes, an interval may grow to
     */
    IntervalList(int maxMessageSize) {
        this.maxMessageSize = maxMessageSize;
    }

    /**
     * Returns whether this list contains no intervals.
     *
     * @return true if this list is empty
     */
    boolean isEmpty() {
        return intervals.isEmpty();
    }

    /**
     * Returns what the fragments of every interval in this list are charged in the reassembly
     * queue, the sum of {@link Interval#charge} over them.
     *
     * @return the queue charge of this list
     */
    int totalCharge() {
        var total = 0;
        for (var interval : intervals.values()) {
            total += interval.charge;
        }
        return total;
    }

    /**
     * Returns the intervals in order. Package-private so that tests can inspect them.
     *
     * @return a snapshot of the intervals, sorted by start
     */
    List<Interval<K>> intervals() {
        return List.copyOf(intervals.values());
    }

    /**
     * Adds a new chunk to the list, merging it with existing intervals if possible.
     *
     * <p>This method expects that the data is deduplicated and sanity checked by the caller, e.g.
     * by the DataTracker.
     *
     * @param key  the key of the added chunk
     * @param data the added chunk
     * @return the interval containing the added chunk
     * @throws MessageTooLargeException if the interval containing the chunk holds more than the
     *                                  maximum message size
     */
    Interval<K> add(K key, DataFragment data) {
        var interval = merge(key, data);
        if (interval.bytes > maxMessageSize) {
            throw MessageTooLargeException.INSTANCE;
        }
        return interval;
    }

    private Interval<K> merge(K key, DataFragment data) {
        // The interval immediately to the left (predecessor) and to the right (successor).
        var leftEntry = intervals.lowerEntry(key);
        var rightEntry = intervals.ceilingEntry(key);
        var left = leftEntry == null ? null : leftEntry.getValue();
        var right = rightEntry == null ? null : rightEntry.getValue();

        var extendLeft = left != null && left.end.next().equals(key) && !left.hasEnd && !data.isBeginning();
        var extendRight = right != null && key.next().equals(right.start) && !right.hasBeginning && !data.isEnd();

        if (extendLeft && extendRight) {
            // "Bridge the gap": merge left, new chunk, and right into a single interval.
            intervals.remove(right.start);
            left.end = right.end;
            left.hasEnd = right.hasEnd;
            left.bytes += data.payloadLength() + right.bytes;
            left.charge += ReassemblyQueue.charge(data.payloadLength()) + right.charge;
            left.payload.addLast(data);
            left.payload.addAll(right.payload);
            return left;
        } else if (extendLeft) {
            left.end = key;
            left.hasEnd = data.isEnd();
            left.bytes += data.payloadLength();
            left.charge += ReassemblyQueue.charge(data.payloadLength());
            left.payload.addLast(data);
            return left;
        } else if (extendRight) {
            intervals.remove(right.start);
            right.start = key;
            right.hasBeginning = data.isBeginning();

            // Only update PPID if this chunk is the beginning, as it's only valid then in RFC8260.
            if (data.isBeginning()) {
                right.ppid = data.ppid();
            }
            right.bytes += data.payloadLength();
            right.charge += ReassemblyQueue.charge(data.payloadLength());
            right.payload.addFirst(data);
            intervals.put(key, right);
            return right;
        } else {
            // No merge possible, insert new isolated interval.
            var interval = new Interval<>(key, key, data.isBeginning(), data.isEnd(), data.ppid(), data);
            intervals.put(key, interval);
            return interval;
        }
    }

    /**
     * Removes and returns the provided interval if it is a fully assembled message.
     *
     * @param interval an interval of this list, as returned by {@link #add(ReassemblyKey, DataFragment)}
     * @return the removed interval, or {@code null} if it is not fully assembled
     */
    Interval<K> popIfComplete(Interval<K> interval) {
        if (interval.hasBeginning && interval.hasEnd && intervals.remove(interval.start, interval)) {
            return interval;
        } else {
            return null;
        }
    }

    /**
     * Peeks at the first interval. If it is fully assembled AND satisfies the {@code predicate},
     * removes and returns it.
     *
     * @param predicate the additional condition the first interval must satisfy
     * @return the removed interval, or {@code null} if the list is empty, the first interval is
     *         not fully assembled or the predicate is not satisfied
     */
    Interval<K> popFrontIfCompleteAnd(Predicate<Interval<K>> predicate) {
        var first = intervals.firstEntry();
        if (first == null) {
            return null;
        }
        var interval = first.getValue();

        if (interval.hasBeginning && interval.hasEnd && predicate.test(interval)) {
            intervals.pollFirstEntry();
            return interval;
        } else {
            return null;
        }
    }

    /**
     * Retains only the intervals specified by the predicate.
     *
     * @param predicate returns true for the intervals to keep
     * @return the queue charge of the removed intervals (see {@link Interval#charge})
     */
    int retain(Predicate<Interval<K>> predicate) {
        var bytesRemoved = 0;
        var iterator = intervals.values().iterator();
        while (iterator.hasNext()) {
            var interval = iterator.next();
            if (!predicate.test(interval)) {
                bytesRemoved += interval.charge;
                iterator.remove();
            }
        }
        return bytesRemoved;
    }
}
