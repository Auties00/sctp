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

class MessageIdTest {
    private static final int MAX_U32 = 0xFFFFFFFF; // 4_294_967_295 as raw u32 bits

    @Test
    void midCmp() {
        assertEquals(new MessageId(42), new MessageId(42));
        assertTrue(new MessageId(1).compareTo(new MessageId(0)) > 0);
        assertTrue(new MessageId(0).compareTo(new MessageId(1)) < 0);
        assertTrue(new MessageId(44).compareTo(new MessageId(0)) > 0);
        assertTrue(new MessageId(0).compareTo(new MessageId(44)) < 0);
        assertTrue(new MessageId(100).compareTo(new MessageId(0)) > 0);
        assertTrue(new MessageId(0).compareTo(new MessageId(100)) < 0);
        assertTrue(new MessageId(100).compareTo(new MessageId(44)) > 0);
        assertTrue(new MessageId(44).compareTo(new MessageId(100)) < 0);
        assertTrue(new MessageId(200).compareTo(new MessageId(100)) > 0);
        assertTrue(new MessageId(100).compareTo(new MessageId(200)) < 0);
        assertTrue(new MessageId(255).compareTo(new MessageId(200)) > 0);
        assertTrue(new MessageId(200).compareTo(new MessageId(255)) < 0);
        assertTrue(new MessageId(0).compareTo(new MessageId(MAX_U32)) > 0);
        assertTrue(new MessageId(MAX_U32).compareTo(new MessageId(0)) < 0);
        assertTrue(new MessageId(100).compareTo(new MessageId(MAX_U32)) > 0);
        assertTrue(new MessageId(MAX_U32).compareTo(new MessageId(100)) < 0);
        assertTrue(new MessageId(0).compareTo(new MessageId(MAX_U32)) > 0);
        assertTrue(new MessageId(MAX_U32).compareTo(new MessageId(0)) < 0);
        assertTrue(new MessageId(44).compareTo(new MessageId(MAX_U32)) > 0);
        assertTrue(new MessageId(MAX_U32).compareTo(new MessageId(44)) < 0);
    }

    @Test
    void midIsGreaterThanOnlyWithinHalfOfTheSequenceSpace() {
        assertTrue(new MessageId(1).isGreaterThan(new MessageId(0)));
        assertTrue(new MessageId(0).isGreaterThan(new MessageId(MAX_U32)));
        assertTrue(new MessageId(0x7FFF_FFFF).isGreaterThan(new MessageId(0)));
        assertFalse(new MessageId(0).isGreaterThan(new MessageId(0)));
        assertFalse(new MessageId(0).isGreaterThan(new MessageId(1)));
        // Exactly half of the sequence space apart: neither is greater.
        assertFalse(new MessageId(1 << 31).isGreaterThan(new MessageId(0)));
        assertFalse(new MessageId(0).isGreaterThan(new MessageId(1 << 31)));
    }
}
