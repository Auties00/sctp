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

package com.github.auties00.sctp.packet;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SctpMathTest {
    @Test
    void canRoundUpTo4() {
        // Signed numbers.
        assertEquals(-4, SctpMath.roundUpTo4(-5));
        assertEquals(-4, SctpMath.roundUpTo4(-4));
        assertEquals(0, SctpMath.roundUpTo4(-3));
        assertEquals(0, SctpMath.roundUpTo4(-2));
        assertEquals(0, SctpMath.roundUpTo4(-1));
        assertEquals(0, SctpMath.roundUpTo4(0));
        assertEquals(4, SctpMath.roundUpTo4(1));
        assertEquals(4, SctpMath.roundUpTo4(2));
        assertEquals(4, SctpMath.roundUpTo4(3));
        assertEquals(4, SctpMath.roundUpTo4(4));
        assertEquals(8, SctpMath.roundUpTo4(5));
        assertEquals(8, SctpMath.roundUpTo4(6));
        assertEquals(8, SctpMath.roundUpTo4(7));
        assertEquals(8, SctpMath.roundUpTo4(8));
        assertEquals(10000000000L, SctpMath.roundUpTo4(10000000000L));
        assertEquals(10000000004L, SctpMath.roundUpTo4(10000000001L));

        // Unsigned numbers.
        assertEquals(0, SctpMath.roundUpTo4(0));
        assertEquals(4, SctpMath.roundUpTo4(1));
        assertEquals(4, SctpMath.roundUpTo4(2));
        assertEquals(4, SctpMath.roundUpTo4(3));
        assertEquals(4, SctpMath.roundUpTo4(4));
        assertEquals(8, SctpMath.roundUpTo4(5));
        assertEquals(8, SctpMath.roundUpTo4(6));
        assertEquals(8, SctpMath.roundUpTo4(7));
        assertEquals(8, SctpMath.roundUpTo4(8));
        assertEquals(10000000000L, SctpMath.roundUpTo4(10000000000L));
        assertEquals(10000000004L, SctpMath.roundUpTo4(10000000001L));
    }

    @Test
    void canRoundDownTo4() {
        // Signed numbers.
        assertEquals(-8, SctpMath.roundDownTo4(-5));
        assertEquals(-4, SctpMath.roundDownTo4(-4));
        assertEquals(-4, SctpMath.roundDownTo4(-3));
        assertEquals(-4, SctpMath.roundDownTo4(-2));
        assertEquals(-4, SctpMath.roundDownTo4(-1));
        assertEquals(0, SctpMath.roundDownTo4(0));
        assertEquals(0, SctpMath.roundDownTo4(1));
        assertEquals(0, SctpMath.roundDownTo4(2));
        assertEquals(0, SctpMath.roundDownTo4(3));
        assertEquals(4, SctpMath.roundDownTo4(4));
        assertEquals(4, SctpMath.roundDownTo4(5));
        assertEquals(4, SctpMath.roundDownTo4(6));
        assertEquals(4, SctpMath.roundDownTo4(7));
        assertEquals(8, SctpMath.roundDownTo4(8));
        assertEquals(10000000000L, SctpMath.roundDownTo4(10000000000L));
        assertEquals(10000000000L, SctpMath.roundDownTo4(10000000001L));

        // Unsigned numbers.
        assertEquals(0, SctpMath.roundDownTo4(0));
        assertEquals(0, SctpMath.roundDownTo4(1));
        assertEquals(0, SctpMath.roundDownTo4(2));
        assertEquals(0, SctpMath.roundDownTo4(3));
        assertEquals(4, SctpMath.roundDownTo4(4));
        assertEquals(4, SctpMath.roundDownTo4(5));
        assertEquals(4, SctpMath.roundDownTo4(6));
        assertEquals(4, SctpMath.roundDownTo4(7));
        assertEquals(8, SctpMath.roundDownTo4(8));
        assertEquals(10000000000L, SctpMath.roundDownTo4(10000000000L));
        assertEquals(10000000000L, SctpMath.roundDownTo4(10000000001L));
    }

    @Test
    void isDivisibleBy4() {
        // Signed numbers.
        assertTrue(SctpMath.isDivisibleBy4(-4));
        assertFalse(SctpMath.isDivisibleBy4(-3));
        assertFalse(SctpMath.isDivisibleBy4(-2));
        assertFalse(SctpMath.isDivisibleBy4(1));
        assertTrue(SctpMath.isDivisibleBy4(0));
        assertFalse(SctpMath.isDivisibleBy4(1));
        assertFalse(SctpMath.isDivisibleBy4(2));
        assertFalse(SctpMath.isDivisibleBy4(3));
        assertTrue(SctpMath.isDivisibleBy4(4));
        assertFalse(SctpMath.isDivisibleBy4(5));
        assertFalse(SctpMath.isDivisibleBy4(6));
        assertFalse(SctpMath.isDivisibleBy4(7));
        assertTrue(SctpMath.isDivisibleBy4(8));
        assertTrue(SctpMath.isDivisibleBy4(10000000000L));
        assertFalse(SctpMath.isDivisibleBy4(10000000001L));

        // Unsigned numbers.
        assertTrue(SctpMath.isDivisibleBy4(0));
        assertFalse(SctpMath.isDivisibleBy4(1));
        assertFalse(SctpMath.isDivisibleBy4(2));
        assertFalse(SctpMath.isDivisibleBy4(3));
        assertTrue(SctpMath.isDivisibleBy4(4));
        assertFalse(SctpMath.isDivisibleBy4(5));
        assertFalse(SctpMath.isDivisibleBy4(6));
        assertFalse(SctpMath.isDivisibleBy4(7));
        assertTrue(SctpMath.isDivisibleBy4(8));
        assertTrue(SctpMath.isDivisibleBy4(10000000000L));
        assertFalse(SctpMath.isDivisibleBy4(10000000001L));
    }
}
