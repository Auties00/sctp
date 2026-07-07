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

import com.github.auties00.sctp.PayloadProtocolId;

import java.util.ArrayDeque;

/**
 * A contiguous sequence of assembled chunks.
 *
 * <p>An interval represents a range of reassembled data, from {@link #start} to {@link #end}
 * (both inclusive). It may or may not be a complete message (indicated by {@link #hasBeginning}
 * and {@link #hasEnd}).
 *
 * <p>This is a deliberately mutable value with plain fields: {@link IntervalList} mutates
 * intervals in place when merging adjacent chunks.
 *
 * @param <K> the key type defining ordering and adjacency of fragments
 */
final class Interval<K extends ReassemblyKey<K>> {
    /**
     * The key of the first chunk in this interval.
     */
    K start;

    /**
     * The key of the last chunk in this interval.
     */
    K end;

    /**
     * Whether this interval contains the beginning of a message (B-bit set).
     */
    boolean hasBeginning;

    /**
     * Whether this interval contains the end of a message (E-bit set).
     */
    boolean hasEnd;

    /**
     * The Payload Protocol Identifier (PPID) of the message.
     * Only valid if {@link #hasBeginning} is true (as per RFC 8260).
     */
    PayloadProtocolId ppid;

    /**
     * The payload data chunks that make up this interval.
     */
    final ArrayDeque<byte[]> payload;

    /**
     * Creates an interval spanning a single chunk.
     *
     * @param start        the key of the first chunk in this interval
     * @param end          the key of the last chunk in this interval
     * @param hasBeginning whether this interval contains the beginning of a message
     * @param hasEnd       whether this interval contains the end of a message
     * @param ppid         the payload protocol identifier of the message
     * @param payload      the payload of the single chunk (not copied)
     */
    Interval(K start, K end, boolean hasBeginning, boolean hasEnd, PayloadProtocolId ppid, byte[] payload) {
        this.start = start;
        this.end = end;
        this.hasBeginning = hasBeginning;
        this.hasEnd = hasEnd;
        this.ppid = ppid;
        this.payload = new ArrayDeque<>();
        this.payload.addLast(payload);
    }

    /**
     * Consumes the interval and returns the assembled payload. If the interval holds a single
     * chunk, its buffer is returned directly without copying; otherwise all chunks are
     * concatenated into a new array. In both cases the payload deque is drained.
     *
     * @return the assembled payload
     */
    byte[] collectPayload() {
        if (payload.size() == 1) {
            return payload.pollFirst();
        }
        var totalPayloadLength = 0;
        for (var part : payload) {
            totalPayloadLength += part.length;
        }
        var result = new byte[totalPayloadLength];
        var offset = 0;
        byte[] part;
        while ((part = payload.pollFirst()) != null) {
            System.arraycopy(part, 0, result, offset, part.length);
            offset += part.length;
        }
        return result;
    }
}
