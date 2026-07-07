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

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TransmissionSequenceNumberTest {
    private static final int LARGE_TSN_OFFSET = 1_000_000;
    private static final int MAX_U32 = 0xFFFFFFFF; // 4_294_967_295 as raw u32 bits

    @Test
    void tsnCmp() {
        assertEquals(new TransmissionSequenceNumber(42), new TransmissionSequenceNumber(42));
        assertTrue(new TransmissionSequenceNumber(1).compareTo(new TransmissionSequenceNumber(0)) > 0);
        assertTrue(new TransmissionSequenceNumber(0).compareTo(new TransmissionSequenceNumber(1)) < 0);
        assertTrue(new TransmissionSequenceNumber(44).compareTo(new TransmissionSequenceNumber(0)) > 0);
        assertTrue(new TransmissionSequenceNumber(0).compareTo(new TransmissionSequenceNumber(44)) < 0);
        assertTrue(new TransmissionSequenceNumber(100).compareTo(new TransmissionSequenceNumber(0)) > 0);
        assertTrue(new TransmissionSequenceNumber(0).compareTo(new TransmissionSequenceNumber(100)) < 0);
        assertTrue(new TransmissionSequenceNumber(100).compareTo(new TransmissionSequenceNumber(44)) > 0);
        assertTrue(new TransmissionSequenceNumber(44).compareTo(new TransmissionSequenceNumber(100)) < 0);
        assertTrue(new TransmissionSequenceNumber(200).compareTo(new TransmissionSequenceNumber(100)) > 0);
        assertTrue(new TransmissionSequenceNumber(100).compareTo(new TransmissionSequenceNumber(200)) < 0);
        assertTrue(new TransmissionSequenceNumber(255).compareTo(new TransmissionSequenceNumber(200)) > 0);
        assertTrue(new TransmissionSequenceNumber(200).compareTo(new TransmissionSequenceNumber(255)) < 0);
        assertTrue(new TransmissionSequenceNumber(0).compareTo(new TransmissionSequenceNumber(MAX_U32)) > 0);
        assertTrue(new TransmissionSequenceNumber(MAX_U32).compareTo(new TransmissionSequenceNumber(0)) < 0);
        assertTrue(new TransmissionSequenceNumber(100).compareTo(new TransmissionSequenceNumber(MAX_U32)) > 0);
        assertTrue(new TransmissionSequenceNumber(MAX_U32).compareTo(new TransmissionSequenceNumber(100)) < 0);
        assertTrue(new TransmissionSequenceNumber(0).compareTo(new TransmissionSequenceNumber(MAX_U32)) > 0);
        assertTrue(new TransmissionSequenceNumber(MAX_U32).compareTo(new TransmissionSequenceNumber(0)) < 0);
        assertTrue(new TransmissionSequenceNumber(44).compareTo(new TransmissionSequenceNumber(MAX_U32)) > 0);
        assertTrue(new TransmissionSequenceNumber(MAX_U32).compareTo(new TransmissionSequenceNumber(44)) < 0);
    }

    @Test
    void tsnNextAndPrevValue() {
        var tsn1 = new TransmissionSequenceNumber(MAX_U32 - 1);
        var tsn2 = new TransmissionSequenceNumber(MAX_U32);
        var tsn3 = new TransmissionSequenceNumber(0);
        var tsn4 = new TransmissionSequenceNumber(1);

        assertEquals(tsn2, tsn1.plus(1));
        assertEquals(tsn3, tsn2.plus(1));
        assertEquals(tsn4, tsn3.plus(1));

        assertEquals(tsn3, tsn4.minus(1));
        assertEquals(tsn2, tsn3.minus(1));
        assertEquals(tsn1, tsn2.minus(1));
    }

    @Test
    void tsnIncrement() {
        var tsn1 = new TransmissionSequenceNumber(MAX_U32 - 1);
        var tsn2 = new TransmissionSequenceNumber(MAX_U32);
        var tsn3 = new TransmissionSequenceNumber(0);
        var tsn4 = new TransmissionSequenceNumber(1);

        tsn1 = tsn1.plus(1);
        assertEquals(tsn2, tsn1);

        tsn1 = tsn1.plus(1);
        assertEquals(tsn3, tsn1);

        tsn1 = tsn1.plus(1);
        assertEquals(tsn4, tsn1);
    }

    @Test
    void tsnDistanceTo() {
        var tsn1 = new TransmissionSequenceNumber(MAX_U32 - LARGE_TSN_OFFSET);
        var tsn2 = new TransmissionSequenceNumber(MAX_U32 - 1);
        var tsn3 = new TransmissionSequenceNumber(MAX_U32);
        var tsn4 = new TransmissionSequenceNumber(0);
        var tsn5 = new TransmissionSequenceNumber(1);
        var tsn6 = new TransmissionSequenceNumber(LARGE_TSN_OFFSET);

        assertEquals(LARGE_TSN_OFFSET - 1, tsn1.distanceTo(tsn2));
        assertEquals(LARGE_TSN_OFFSET, tsn1.distanceTo(tsn3));
        assertEquals(LARGE_TSN_OFFSET + 1, tsn1.distanceTo(tsn4));
        assertEquals(LARGE_TSN_OFFSET + 2, tsn1.distanceTo(tsn5));
        assertEquals(LARGE_TSN_OFFSET + 1 + LARGE_TSN_OFFSET, tsn1.distanceTo(tsn6));

        assertEquals(LARGE_TSN_OFFSET - 1, tsn2.distanceTo(tsn1));
        assertEquals(1, tsn2.distanceTo(tsn3));
        assertEquals(2, tsn2.distanceTo(tsn4));
        assertEquals(3, tsn2.distanceTo(tsn5));
        assertEquals(2 + LARGE_TSN_OFFSET, tsn2.distanceTo(tsn6));

        assertEquals(LARGE_TSN_OFFSET, tsn3.distanceTo(tsn1));
        assertEquals(1, tsn3.distanceTo(tsn2));
        assertEquals(1, tsn3.distanceTo(tsn4));
        assertEquals(2, tsn3.distanceTo(tsn5));
        assertEquals(1 + LARGE_TSN_OFFSET, tsn3.distanceTo(tsn6));

        assertEquals(1 + LARGE_TSN_OFFSET, tsn4.distanceTo(tsn1));
        assertEquals(2, tsn4.distanceTo(tsn2));
        assertEquals(1, tsn4.distanceTo(tsn3));
        assertEquals(1, tsn4.distanceTo(tsn5));
        assertEquals(LARGE_TSN_OFFSET, tsn4.distanceTo(tsn6));

        assertEquals(2 + LARGE_TSN_OFFSET, tsn5.distanceTo(tsn1));
        assertEquals(3, tsn5.distanceTo(tsn2));
        assertEquals(2, tsn5.distanceTo(tsn3));
        assertEquals(1, tsn5.distanceTo(tsn4));
        assertEquals(LARGE_TSN_OFFSET - 1, tsn5.distanceTo(tsn6));

        assertEquals(LARGE_TSN_OFFSET + 1 + LARGE_TSN_OFFSET, tsn6.distanceTo(tsn1));
        assertEquals(LARGE_TSN_OFFSET + 2, tsn6.distanceTo(tsn2));
        assertEquals(LARGE_TSN_OFFSET + 1, tsn6.distanceTo(tsn3));
        assertEquals(LARGE_TSN_OFFSET, tsn6.distanceTo(tsn4));
        assertEquals(LARGE_TSN_OFFSET - 1, tsn6.distanceTo(tsn5));
    }
}
