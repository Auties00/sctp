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

package com.github.auties00.sctp.receive;

import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.support.DataSequencer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class IntervalListTest {
    // A simple key that wraps around a TSN, which wraps around at u32::MAX.
    private record TestKey(TransmissionSequenceNumber tsn) implements ReassemblyKey<TestKey> {
        @Override
        public TestKey next() {
            return new TestKey(tsn.plus(1));
        }

        @Override
        public int compareTo(TestKey other) {
            return tsn.compareTo(other.tsn);
        }
    }

    private static byte[] bytes(String payload) {
        return payload.getBytes(StandardCharsets.US_ASCII);
    }

    private static byte[][] payloads(Interval<TestKey> interval) {
        return interval.payload.stream().map(DataFragment::payloadBytes).toArray(byte[][]::new);
    }

    @Test
    void addIndependentIntervals() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        // Add [3]
        var idx = list.add(new TestKey(new TransmissionSequenceNumber(3)), seq.ordered(bytes("p0"), "BE"));
        assertSame(list.intervals().get(0), idx);
        assertEquals(1, list.intervals().size());

        // Add [5] -> should be index 1
        idx = list.add(new TestKey(new TransmissionSequenceNumber(5)), seq.ordered(bytes("p1"), "BE"));
        assertSame(list.intervals().get(1), idx);
        assertEquals(2, list.intervals().size());

        // Add [1] -> should be index 0
        idx = list.add(new TestKey(new TransmissionSequenceNumber(1)), seq.ordered(bytes("p2"), "BE"));
        assertSame(list.intervals().get(0), idx);
        assertEquals(3, list.intervals().size());

        // Verify content
        assertEquals(new TestKey(new TransmissionSequenceNumber(1)), list.intervals().get(0).start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(3)), list.intervals().get(1).start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(5)), list.intervals().get(2).start);
    }

    @Test
    void addMergeLeft() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        // [10] (Begin)
        list.add(new TestKey(new TransmissionSequenceNumber(10)), seq.ordered(bytes("p0"), "B"));

        // Add [11] (Middle) -> merges with [10]
        var idx = list.add(new TestKey(new TransmissionSequenceNumber(11)), seq.ordered(bytes("p1"), ""));

        // Should still be index 0, one interval
        assertSame(list.intervals().get(0), idx);
        assertEquals(1, list.intervals().size());
        assertEquals(new TestKey(new TransmissionSequenceNumber(10)), list.intervals().get(0).start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(11)), list.intervals().get(0).end);
        assertEquals(2, list.intervals().get(0).payload.size());
    }

    @Test
    void addMergeRight() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        // [11] (End)
        list.add(new TestKey(new TransmissionSequenceNumber(11)), seq.ordered(bytes("p1"), "E"));

        // Add [10] (Begin) -> merges with [11]
        var idx = list.add(new TestKey(new TransmissionSequenceNumber(10)), seq.ordered(bytes("p0"), "B"));

        assertSame(list.intervals().get(0), idx);
        assertEquals(1, list.intervals().size());
        assertEquals(new TestKey(new TransmissionSequenceNumber(10)), list.intervals().get(0).start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(11)), list.intervals().get(0).end);
        // Verify payload order
        assertArrayEquals(new byte[][]{bytes("p0"), bytes("p1")},
                payloads(list.intervals().get(0)));
        // Verify PPID inherited from Begin chunk
        assertEquals(new PayloadProtocolId(53), list.intervals().get(0).ppid);
    }

    @Test
    void addDoesntMergeRightOnBeginEndBorder() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        // [11] (End)
        var idx = list.add(new TestKey(new TransmissionSequenceNumber(11)), seq.unordered(bytes("p1"), "E"));
        assertSame(list.intervals().get(0), idx);

        // Add [12] (Begin) -> will not merge with [11], as they are from different messages.
        idx = list.add(new TestKey(new TransmissionSequenceNumber(12)), seq.unordered(bytes("p2"), "B"));
        assertSame(list.intervals().get(1), idx);

        assertEquals(2, list.intervals().size());
        assertEquals(new TestKey(new TransmissionSequenceNumber(11)), list.intervals().get(0).start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(11)), list.intervals().get(0).end);
        assertArrayEquals(new byte[][]{bytes("p1")}, payloads(list.intervals().get(0)));
        assertFalse(list.intervals().get(0).hasBeginning);
        assertTrue(list.intervals().get(0).hasEnd);

        assertEquals(new TestKey(new TransmissionSequenceNumber(12)), list.intervals().get(1).start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(12)), list.intervals().get(1).end);
        assertArrayEquals(new byte[][]{bytes("p2")}, payloads(list.intervals().get(1)));
        assertTrue(list.intervals().get(1).hasBeginning);
        assertFalse(list.intervals().get(1).hasEnd);
    }

    @Test
    void addMergeBothFillingGap() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        // [10] (Begin)
        list.add(new TestKey(new TransmissionSequenceNumber(10)), seq.ordered(bytes("p0"), "B"));
        // [12] (End)
        list.add(new TestKey(new TransmissionSequenceNumber(12)), seq.ordered(bytes("p2"), "E"));
        assertEquals(2, list.intervals().size());

        // Add [11] (Middle) -> merges both [10] and [12]
        var idx = list.add(new TestKey(new TransmissionSequenceNumber(11)), seq.ordered(bytes("p1"), ""));

        assertSame(list.intervals().get(0), idx);
        assertEquals(1, list.intervals().size());
        var interval = list.intervals().get(0);
        assertEquals(new TestKey(new TransmissionSequenceNumber(10)), interval.start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(12)), interval.end);
        assertTrue(interval.hasBeginning);
        assertTrue(interval.hasEnd);
        assertArrayEquals(new byte[][]{bytes("p0"), bytes("p1"), bytes("p2")},
                payloads(interval));
    }

    @Test
    void addWrappingInterval() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        // [u32::MAX] (Begin)
        list.add(new TestKey(new TransmissionSequenceNumber(0xFFFFFFFF)), seq.ordered(bytes("p0"), "B"));

        // Add [0] (End) -> should merge because u32::MAX + 1 == 0 (wrapped)
        var idx = list.add(new TestKey(new TransmissionSequenceNumber(0)), seq.ordered(bytes("p1"), "E"));

        assertSame(list.intervals().get(0), idx);
        assertEquals(1, list.intervals().size());
        var interval = list.intervals().get(0);
        assertEquals(new TestKey(new TransmissionSequenceNumber(0xFFFFFFFF)), interval.start);
        assertEquals(new TestKey(new TransmissionSequenceNumber(0)), interval.end);
        assertTrue(interval.hasEnd);
        assertTrue(interval.hasBeginning);
        assertEquals(2, interval.payload.size());
        assertArrayEquals(new byte[][]{bytes("p0"), bytes("p1")}, payloads(interval));
    }

    @Test
    void popIfCompleteExtractsAssembled() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        // [10] Complete
        list.add(new TestKey(new TransmissionSequenceNumber(10)), seq.ordered(bytes("p0"), "BE"));
        // [12] Incomplete
        list.add(new TestKey(new TransmissionSequenceNumber(12)), seq.ordered(bytes("p1"), "B"));

        assertEquals(2, list.intervals().size());

        // Try pop incomplete
        assertNull(list.popIfComplete(list.intervals().get(1)));
        assertEquals(2, list.intervals().size());

        // Pop complete
        var popped = list.popIfComplete(list.intervals().get(0));
        assertNotNull(popped, "Should pop");
        assertEquals(new TestKey(new TransmissionSequenceNumber(10)), popped.start);
        assertEquals(1, list.intervals().size());
        assertEquals(new TestKey(new TransmissionSequenceNumber(12)), list.intervals().get(0).start);
    }

    @Test
    void retainRemovesMatchingIntervals() {
        var list = new IntervalList<TestKey>(Integer.MAX_VALUE);
        var seq = new DataSequencer(new StreamId(0));

        list.add(new TestKey(new TransmissionSequenceNumber(10)), seq.ordered(bytes("p0"), "BE"));
        list.add(new TestKey(new TransmissionSequenceNumber(20)), seq.ordered(bytes("p1"), "BE"));
        list.add(new TestKey(new TransmissionSequenceNumber(30)), seq.ordered(bytes("p2"), "BE"));

        // Remove intervals > 15
        var removedBytes =
                list.retain(interval -> interval.start.compareTo(new TestKey(new TransmissionSequenceNumber(15))) <= 0);

        assertEquals(1, list.intervals().size());
        assertEquals(new TestKey(new TransmissionSequenceNumber(10)), list.intervals().get(0).start);
        assertEquals(2 * ReassemblyQueue.MIN_ENTRY_CHARGE_BYTES, removedBytes);
    }
}
