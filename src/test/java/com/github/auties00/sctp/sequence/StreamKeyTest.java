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
//
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp), Copyright 2025 The dcSCTP Authors

package com.github.auties00.sctp.sequence;

// These tests have no counterpart in types.rs: the Rust ordering is a derived Ord, whose
// semantics (variant order first, then payload) had to be replicated by hand in Java. They pin
// down that contract, because sorted collections depend on it.

import com.github.auties00.sctp.StreamId;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.TreeSet;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StreamKeyTest {
    @Test
    void newSelectsVariant() {
        var ordered = new StreamKey(false, new StreamId(1));
        assertTrue(ordered.isOrdered());
        assertFalse(ordered.isUnordered());
        assertEquals(new StreamId(1), ordered.id());

        var unordered = new StreamKey(true, new StreamId(2));
        assertFalse(unordered.isOrdered());
        assertTrue(unordered.isUnordered());
        assertEquals(new StreamId(2), unordered.id());

        assertEquals(ordered, StreamKey.ordered(new StreamId(1)));
        assertEquals(unordered, StreamKey.unordered(new StreamId(2)));
    }

    @Test
    void equalityRequiresSameVariantAndId() {
        assertEquals(StreamKey.ordered(new StreamId(1)), StreamKey.ordered(new StreamId(1)));
        assertEquals(StreamKey.unordered(new StreamId(1)), StreamKey.unordered(new StreamId(1)));
        assertNotEquals(StreamKey.ordered(new StreamId(1)), StreamKey.unordered(new StreamId(1)));
        assertNotEquals(StreamKey.ordered(new StreamId(1)), StreamKey.ordered(new StreamId(2)));
    }

    @Test
    void orderedComparesLessThanUnorderedRegardlessOfId() {
        // The derived Rust Ord compares the variant first: Ordered < Unordered.
        assertTrue(StreamKey.ordered(new StreamId(65535)).compareTo(StreamKey.unordered(new StreamId(0))) < 0);
        assertTrue(StreamKey.unordered(new StreamId(0)).compareTo(StreamKey.ordered(new StreamId(65535))) > 0);
        assertTrue(StreamKey.ordered(new StreamId(1)).compareTo(StreamKey.unordered(new StreamId(1))) < 0);
    }

    @Test
    void comparesByIdWithinSameVariant() {
        // StreamId's derived Ord is plain u16 numeric order, NOT serial number arithmetic.
        assertEquals(0, StreamKey.ordered(new StreamId(5)).compareTo(StreamKey.ordered(new StreamId(5))));
        assertTrue(StreamKey.ordered(new StreamId(1)).compareTo(StreamKey.ordered(new StreamId(2))) < 0);
        assertTrue(StreamKey.ordered(new StreamId(2)).compareTo(StreamKey.ordered(new StreamId(1))) > 0);
        assertTrue(StreamKey.unordered(new StreamId(1)).compareTo(StreamKey.unordered(new StreamId(2))) < 0);
        assertTrue(StreamKey.unordered(new StreamId(0)).compareTo(StreamKey.unordered(new StreamId(65535))) < 0);
        assertTrue(StreamKey.ordered(new StreamId(0)).compareTo(StreamKey.ordered(new StreamId(65535))) < 0);
    }

    @Test
    void sortsAllOrderedKeysBeforeAllUnorderedKeys() {
        var keys = new TreeSet<StreamKey>();
        keys.add(StreamKey.unordered(new StreamId(1)));
        keys.add(StreamKey.ordered(new StreamId(2)));
        keys.add(StreamKey.unordered(new StreamId(0)));
        keys.add(StreamKey.ordered(new StreamId(1)));

        assertEquals(
                List.of(
                        StreamKey.ordered(new StreamId(1)),
                        StreamKey.ordered(new StreamId(2)),
                        StreamKey.unordered(new StreamId(0)),
                        StreamKey.unordered(new StreamId(1))),
                List.copyOf(keys));
    }
}
