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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class StreamSequenceNumberTest {
    private static final int MAX_U16 = 65_535;

    @Test
    void ssnCmp() {
        assertEquals(new StreamSequenceNumber(42), new StreamSequenceNumber(42));
        assertTrue(new StreamSequenceNumber(1).compareTo(new StreamSequenceNumber(0)) > 0);
        assertTrue(new StreamSequenceNumber(0).compareTo(new StreamSequenceNumber(1)) < 0);
        assertTrue(new StreamSequenceNumber(44).compareTo(new StreamSequenceNumber(0)) > 0);
        assertTrue(new StreamSequenceNumber(0).compareTo(new StreamSequenceNumber(44)) < 0);
        assertTrue(new StreamSequenceNumber(100).compareTo(new StreamSequenceNumber(0)) > 0);
        assertTrue(new StreamSequenceNumber(0).compareTo(new StreamSequenceNumber(100)) < 0);
        assertTrue(new StreamSequenceNumber(100).compareTo(new StreamSequenceNumber(44)) > 0);
        assertTrue(new StreamSequenceNumber(44).compareTo(new StreamSequenceNumber(100)) < 0);
        assertTrue(new StreamSequenceNumber(200).compareTo(new StreamSequenceNumber(100)) > 0);
        assertTrue(new StreamSequenceNumber(100).compareTo(new StreamSequenceNumber(200)) < 0);
        assertTrue(new StreamSequenceNumber(255).compareTo(new StreamSequenceNumber(200)) > 0);
        assertTrue(new StreamSequenceNumber(200).compareTo(new StreamSequenceNumber(255)) < 0);
        assertTrue(new StreamSequenceNumber(0).compareTo(new StreamSequenceNumber(MAX_U16)) > 0);
        assertTrue(new StreamSequenceNumber(MAX_U16).compareTo(new StreamSequenceNumber(0)) < 0);
        assertTrue(new StreamSequenceNumber(100).compareTo(new StreamSequenceNumber(MAX_U16)) > 0);
        assertTrue(new StreamSequenceNumber(MAX_U16).compareTo(new StreamSequenceNumber(100)) < 0);
        assertTrue(new StreamSequenceNumber(0).compareTo(new StreamSequenceNumber(MAX_U16)) > 0);
        assertTrue(new StreamSequenceNumber(MAX_U16).compareTo(new StreamSequenceNumber(0)) < 0);
        assertTrue(new StreamSequenceNumber(44).compareTo(new StreamSequenceNumber(MAX_U16)) > 0);
        assertTrue(new StreamSequenceNumber(MAX_U16).compareTo(new StreamSequenceNumber(44)) < 0);
    }

    @Test
    void ssnNextAndPrevValue() {
        var ssn1 = new StreamSequenceNumber(MAX_U16 - 1);
        var ssn2 = new StreamSequenceNumber(MAX_U16);
        var ssn3 = new StreamSequenceNumber(0);
        var ssn4 = new StreamSequenceNumber(1);

        assertEquals(ssn2, ssn1.plus(1));
        assertEquals(ssn3, ssn2.plus(1));
        assertEquals(ssn4, ssn3.plus(1));

        assertEquals(ssn3, ssn4.minus(1));
        assertEquals(ssn2, ssn3.minus(1));
        assertEquals(ssn1, ssn2.minus(1));
    }

    @Test
    void ssnIncrement() {
        var ssn1 = new StreamSequenceNumber(MAX_U16 - 1);
        var ssn2 = new StreamSequenceNumber(MAX_U16);
        var ssn3 = new StreamSequenceNumber(0);
        var ssn4 = new StreamSequenceNumber(1);

        ssn1 = ssn1.plus(1);
        assertEquals(ssn2, ssn1);

        ssn1 = ssn1.plus(1);
        assertEquals(ssn3, ssn1);

        ssn1 = ssn1.plus(1);
        assertEquals(ssn4, ssn1);
    }

    @Test
    void ssnIsGreaterThanOnlyWithinHalfOfTheSequenceSpace() {
        assertTrue(new StreamSequenceNumber(1).isGreaterThan(new StreamSequenceNumber(0)));
        assertTrue(new StreamSequenceNumber(0).isGreaterThan(new StreamSequenceNumber(MAX_U16)));
        assertTrue(new StreamSequenceNumber(0x7FFF).isGreaterThan(new StreamSequenceNumber(0)));
        assertFalse(new StreamSequenceNumber(0).isGreaterThan(new StreamSequenceNumber(0)));
        assertFalse(new StreamSequenceNumber(0).isGreaterThan(new StreamSequenceNumber(1)));
        // Exactly half of the sequence space apart: neither is greater.
        assertFalse(new StreamSequenceNumber(0x8000).isGreaterThan(new StreamSequenceNumber(0)));
        assertFalse(new StreamSequenceNumber(0).isGreaterThan(new StreamSequenceNumber(0x8000)));
    }
}
