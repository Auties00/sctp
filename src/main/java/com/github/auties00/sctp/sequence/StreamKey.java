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

package com.github.auties00.sctp.sequence;

import com.github.auties00.sctp.StreamId;

import java.util.Objects;

/**
 * Ordered/Unordered stream identifiers.
 *
 * <p>Ordered and unordered streams are actually separate in many parts of SCTP even though the API
 * exposes both stream types as a single one. When necessary to separate the two, this type is used
 * internally. Called {@code StreamKey} to differentiate itself with {@link StreamId}.
 *
 * <p>The ordering is deliberate and exact: first by variant (every ordered key is less than
 * every unordered key), then by stream id in plain numeric (u16) order. This ordering feeds
 * sorted collections such as {@code TreeMap}, so it must not be changed.
 *
 * @param unordered true if this key identifies the unordered part of the stream
 * @param id        the stream id
 */
public record StreamKey(boolean unordered, StreamId id) implements Comparable<StreamKey> {
    /**
     * Validates the components.
     *
     * @param unordered true if this key identifies the unordered part of the stream
     * @param id        the stream id, which must not be null
     */
    public StreamKey {
        Objects.requireNonNull(id, "id");
    }

    /**
     * Creates a key for the ordered part of a stream.
     *
     * @param id the stream id
     * @return an ordered stream key
     */
    public static StreamKey ordered(StreamId id) {
        return new StreamKey(false, id);
    }

    /**
     * Creates a key for the unordered part of a stream.
     *
     * @param id the stream id
     * @return an unordered stream key
     */
    public static StreamKey unordered(StreamId id) {
        return new StreamKey(true, id);
    }

    /**
     * Returns whether this key identifies the ordered part of a stream.
     *
     * @return true if this key is ordered
     */
    public boolean isOrdered() {
        return !unordered;
    }

    /**
     * Returns whether this key identifies the unordered part of a stream.
     *
     * @return true if this key is unordered
     */
    public boolean isUnordered() {
        return unordered;
    }

    /**
     * Compares this key with {@code other}: variant
     * order first (Ordered is less than Unordered), then stream id in plain numeric order.
     *
     * @param other the key to compare with
     * @return a negative value, zero or a positive value if this key is less than, equal to or
     *         greater than {@code other}
     */
    @Override
    public int compareTo(StreamKey other) {
        if (unordered != other.unordered) {
            return unordered ? 1 : -1;
        }
        return Integer.compare(id.value(), other.id.value());
    }

    /**
     * Returns a representation naming the variant, for example {@code Ordered(1)}.
     *
     * @return the string representation
     */
    @Override
    public String toString() {
        return (unordered ? "Unordered(" : "Ordered(") + id.value() + ")";
    }
}
