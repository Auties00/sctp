// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class SctpImplementationTest {
    @Test
    void asciiFactoryEncodesTheSignatureBigEndian() {
        var custom = SctpImplementation.of("test", "tsSCTP10");
        assertEquals("test", custom.name());
        assertEquals(0x7473534354503130L, custom.cookieSignature());
        assertEquals(SctpImplementation.of("test", 0x7473534354503130L), custom);
    }

    @Test
    void constantsCarryTheirDocumentedSignatures() {
        assertEquals(SctpImplementation.of("x", "jvSCTP10").cookieSignature(),
                SctpImplementation.DCSCTP_JAVA.cookieSignature());
        assertEquals(SctpImplementation.of("x", "dcSCTPr0").cookieSignature(),
                SctpImplementation.DCSCTP_RUST.cookieSignature());
        assertEquals(SctpImplementation.of("x", "dcSCTP00").cookieSignature(),
                SctpImplementation.DCSCTP_CPP.cookieSignature());
        assertEquals(SctpImplementation.of("x", "KAME-BSD").cookieSignature(),
                SctpImplementation.USRSCTP.cookieSignature());
        assertEquals("unknown", SctpImplementation.UNKNOWN.name());
        assertEquals(0, SctpImplementation.UNKNOWN.cookieSignature());
    }

    @Test
    void asciiFactoryRejectsSignaturesOfTheWrongLength() {
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("test", "short"));
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("test", "tsSCTP1"));
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("test", "tsSCTP100"));
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("test", ""));
    }

    @Test
    void asciiFactoryRejectsNonAsciiSignatures() {
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("test", "tsSCTP1é"));
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("test", "€" + "SCTP100"));
    }

    @Test
    void constructionValidatesTheName() {
        assertThrows(NullPointerException.class,
                () -> SctpImplementation.of(null, "tsSCTP10"));
        assertThrows(NullPointerException.class,
                () -> new SctpImplementation(null, 1));
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("", "tsSCTP10"));
        assertThrows(IllegalArgumentException.class,
                () -> SctpImplementation.of("   ", 1));
    }

    @Test
    void asciiFactoryRejectsNullSignatures() {
        assertThrows(NullPointerException.class,
                () -> SctpImplementation.of("test", (String) null));
    }
}
