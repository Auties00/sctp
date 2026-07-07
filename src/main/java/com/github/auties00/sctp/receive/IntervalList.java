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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;

/**
 * A list of non-overlapping, non-adjacent sorted intervals of received chunks.
 *
 * @param <K> the key type defining ordering and adjacency of fragments
 */
final class IntervalList<K extends ReassemblyKey<K>> {
    /**
     * The intervals, kept sorted by {@link Interval#start}. Package-private so that tests can
     * inspect it.
     */
    final ArrayList<Interval<K>> intervals = new ArrayList<>();

    /**
     * Returns whether this list contains no intervals.
     *
     * @return true if this list is empty
     */
    boolean isEmpty() {
        return intervals.isEmpty();
    }

    /**
     * Adds a new chunk to the list, merging it with existing intervals if possible.
     *
     * <p>This method expects that the data is deduplicated and sanity checked by the caller, e.g.
     * by the DataTracker.
     *
     * @param key  the key of the added chunk
     * @param data the added chunk
     * @return the index of the interval containing the added chunk
     */
    int add(K key, DataFragment data) {
        // Find the insertion point or the interval that starts after this chunk.
        var idx = partitionPoint(intervals, key);

        // Check if we can extend the interval immediately to the left (predecessor).
        var extendLeft = false;
        if (idx > 0) {
            var left = intervals.get(idx - 1);
            extendLeft = left.end.next().equals(key) && !left.hasEnd && !data.isBeginning();
        }

        // Check if we can extend the interval immediately to the right (successor).
        var extendRight = false;
        if (idx < intervals.size()) {
            var right = intervals.get(idx);
            extendRight = key.next().equals(right.start) && !right.hasBeginning && !data.isEnd();
        }

        if (extendLeft && extendRight) {
            // "Bridge the gap": merge left, new chunk, and right into a single interval.
            var right = intervals.remove(idx);
            var left = intervals.get(idx - 1);

            left.end = right.end;
            left.hasEnd = right.hasEnd;
            left.payload.addLast(data.payload());
            left.payload.addAll(right.payload);
            return idx - 1;
        } else if (extendLeft) {
            var left = intervals.get(idx - 1);
            left.end = key;
            left.hasEnd = data.isEnd();
            left.payload.addLast(data.payload());
            return idx - 1;
        } else if (extendRight) {
            var right = intervals.get(idx);
            right.start = key;
            right.hasBeginning = data.isBeginning();

            // Only update PPID if this chunk is the beginning, as it's only valid then in RFC8260.
            if (data.isBeginning()) {
                right.ppid = data.ppid();
            }
            right.payload.addFirst(data.payload());
            return idx;
        } else {
            // No merge possible, insert new isolated interval.
            intervals.add(idx,
                    new Interval<>(key, key, data.isBeginning(), data.isEnd(), data.ppid(), data.payload()));
            return idx;
        }
    }

    /**
     * Checks if the interval at {@code idx} is a fully assembled message, which removes and
     * returns it.
     *
     * @param idx the index of the interval to check
     * @return the removed interval, or {@code null} if it is not fully assembled
     */
    Interval<K> popIfComplete(int idx) {
        if (idx < intervals.size()
                && intervals.get(idx).hasBeginning
                && intervals.get(idx).hasEnd) {
            return intervals.remove(idx);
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
        if (intervals.isEmpty()) {
            return null;
        }
        var interval = intervals.getFirst();

        if (interval.hasBeginning && interval.hasEnd && predicate.test(interval)) {
            return intervals.remove(0);
        } else {
            return null;
        }
    }

    /**
     * Retains only the intervals specified by the predicate.
     *
     * @param predicate returns true for the intervals to keep
     * @return the total number of bytes (payload size) that were removed
     */
    int retain(Predicate<Interval<K>> predicate) {
        var bytesRemoved = 0;
        var iterator = intervals.iterator();
        while (iterator.hasNext()) {
            var interval = iterator.next();
            if (!predicate.test(interval)) {
                for (var part : interval.payload) {
                    bytesRemoved += part.length;
                }
                iterator.remove();
            }
        }
        return bytesRemoved;
    }

    /**
     * Returns the index of the first interval whose start does not precede {@code key}: the
     * partition point of the list. The list is assumed to be partitioned: all intervals starting
     * before {@code key} precede all intervals that do not. Returns the list size if every
     * interval starts before {@code key}. The key is passed explicitly so the probing needs no
     * capturing predicate.
     *
     * <p>This is deliberately NOT {@code Collections.binarySearch}: the keys compare in serial
     * number order, which is formally non-transitive, so the exact probing shape is preserved
     * instead of delegating to a comparator-based search.
     *
     * @param list the partitioned list to search
     * @param key  the key partitioning the list
     * @param <K>  the reassembly key type
     * @return the first index whose interval does not start before {@code key}
     */
    private static <K extends ReassemblyKey<K>> int partitionPoint(List<Interval<K>> list, K key) {
        var low = 0;
        var high = list.size();
        while (low < high) {
            var mid = (low + high) >>> 1;
            if (list.get(mid).start.compareTo(key) < 0) {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        return low;
    }
}
