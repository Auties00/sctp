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

class FragmentSequenceNumberTest {
    private static final int MAX_U32 = 0xFFFFFFFF; // 4_294_967_295 as raw u32 bits

    @Test
    void fsnCmp() {
        assertEquals(new FragmentSequenceNumber(42), new FragmentSequenceNumber(42));
        assertTrue(new FragmentSequenceNumber(1).compareTo(new FragmentSequenceNumber(0)) > 0);
        assertTrue(new FragmentSequenceNumber(0).compareTo(new FragmentSequenceNumber(1)) < 0);
        assertTrue(new FragmentSequenceNumber(1).compareTo(new FragmentSequenceNumber(0)) > 0);
        assertTrue(new FragmentSequenceNumber(0).compareTo(new FragmentSequenceNumber(1)) < 0);
        assertTrue(new FragmentSequenceNumber(44).compareTo(new FragmentSequenceNumber(0)) > 0);
        assertTrue(new FragmentSequenceNumber(0).compareTo(new FragmentSequenceNumber(44)) < 0);
        assertTrue(new FragmentSequenceNumber(100).compareTo(new FragmentSequenceNumber(0)) > 0);
        assertTrue(new FragmentSequenceNumber(0).compareTo(new FragmentSequenceNumber(100)) < 0);
        assertTrue(new FragmentSequenceNumber(100).compareTo(new FragmentSequenceNumber(44)) > 0);
        assertTrue(new FragmentSequenceNumber(44).compareTo(new FragmentSequenceNumber(100)) < 0);
        assertTrue(new FragmentSequenceNumber(200).compareTo(new FragmentSequenceNumber(100)) > 0);
        assertTrue(new FragmentSequenceNumber(100).compareTo(new FragmentSequenceNumber(200)) < 0);
        assertTrue(new FragmentSequenceNumber(255).compareTo(new FragmentSequenceNumber(200)) > 0);
        assertTrue(new FragmentSequenceNumber(200).compareTo(new FragmentSequenceNumber(255)) < 0);
        assertTrue(new FragmentSequenceNumber(0).compareTo(new FragmentSequenceNumber(MAX_U32)) > 0);
        assertTrue(new FragmentSequenceNumber(MAX_U32).compareTo(new FragmentSequenceNumber(0)) < 0);
        assertTrue(new FragmentSequenceNumber(100).compareTo(new FragmentSequenceNumber(MAX_U32)) > 0);
        assertTrue(new FragmentSequenceNumber(MAX_U32).compareTo(new FragmentSequenceNumber(100)) < 0);
        assertTrue(new FragmentSequenceNumber(0).compareTo(new FragmentSequenceNumber(MAX_U32)) > 0);
        assertTrue(new FragmentSequenceNumber(MAX_U32).compareTo(new FragmentSequenceNumber(0)) < 0);
        assertTrue(new FragmentSequenceNumber(44).compareTo(new FragmentSequenceNumber(MAX_U32)) > 0);
        assertTrue(new FragmentSequenceNumber(MAX_U32).compareTo(new FragmentSequenceNumber(44)) < 0);
    }
}
