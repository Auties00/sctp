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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

class WireTest {
    @Test
    void readBigEndian() {
        var buf = new byte[]{1, 2, 3, 4, 5, 6, 7, 8};
        assertEquals(0x0102, Wire.readU16(buf, 0));
        assertEquals(0x01020304, Wire.readU32(buf, 0));
        assertEquals(0x0102030405060708L, Wire.readU64(buf, 0));
    }

    @Test
    void readsAtOffset() {
        var buf = new byte[]{0, 0, 0, 1, 2, 3, 4, 5, 6, 7, 8, 0};
        assertEquals(0x0102, Wire.readU16(buf, 3));
        assertEquals(0x01020304, Wire.readU32(buf, 3));
        assertEquals(0x0102030405060708L, Wire.readU64(buf, 3));
        assertEquals(0x0203, Wire.readU16(buf, 4));
    }

    @Test
    void writeBigEndian() {
        var buf = new byte[8];
        Wire.writeU16(buf, 0, 0xcafe);
        assertArrayEquals(new byte[]{(byte) 0xca, (byte) 0xfe, 0, 0, 0, 0, 0, 0}, buf);
        Wire.writeU32(buf, 0, 0xdeadbeef);
        assertArrayEquals(new byte[]{(byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef, 0, 0, 0, 0}, buf);
        Wire.writeU64(buf, 0, 0xdeadbeefbaadf00dL);
        assertArrayEquals(
                new byte[]{
                        (byte) 0xde, (byte) 0xad, (byte) 0xbe, (byte) 0xef,
                        (byte) 0xba, (byte) 0xad, (byte) 0xf0, (byte) 0x0d
                },
                buf);
    }

    @Test
    void writesAtOffsetLeavingNeighborsUntouched() {
        var buf = new byte[]{0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f};
        Wire.writeU16(buf, 2, 0x0102);
        assertArrayEquals(new byte[]{0x7f, 0x7f, 1, 2, 0x7f, 0x7f}, buf);

        buf = new byte[]{0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f};
        Wire.writeU32(buf, 1, 0x01020304);
        assertArrayEquals(new byte[]{0x7f, 1, 2, 3, 4, 0x7f}, buf);

        buf = new byte[]{0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f, 0x7f};
        Wire.writeU64(buf, 1, 0x0102030405060708L);
        assertArrayEquals(new byte[]{0x7f, 1, 2, 3, 4, 5, 6, 7, 8, 0x7f}, buf);
    }

    @Test
    void readU16ReturnsUnsignedRange() {
        var buf = new byte[]{(byte) 0xff, (byte) 0xff};
        assertEquals(0xFFFF, Wire.readU16(buf, 0));

        buf = new byte[]{(byte) 0x80, 0x00};
        assertEquals(0x8000, Wire.readU16(buf, 0));
    }

    @Test
    void readU32ReturnsRawBits() {
        var buf = new byte[]{(byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff};
        assertEquals(-1, Wire.readU32(buf, 0));
        assertEquals(4_294_967_295L, Integer.toUnsignedLong(Wire.readU32(buf, 0)));

        buf = new byte[]{(byte) 0x80, 0, 0, 0};
        assertEquals(0x80000000, Wire.readU32(buf, 0));
    }

    @Test
    void readU64ReturnsRawBits() {
        var buf = new byte[]{
                (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff,
                (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff
        };
        assertEquals(-1L, Wire.readU64(buf, 0));

        buf = new byte[]{(byte) 0x80, 0, 0, 0, 0, 0, 0, 0};
        assertEquals(0x8000000000000000L, Wire.readU64(buf, 0));

        // The low u32 half must not sign-extend into the high half.
        buf = new byte[]{0, 0, 0, 0, (byte) 0xff, (byte) 0xff, (byte) 0xff, (byte) 0xff};
        assertEquals(0x00000000FFFFFFFFL, Wire.readU64(buf, 0));
    }

    @Test
    void roundTripsBoundaryValues() {
        var buf = new byte[8];
        for (var value : new int[]{0, 1, 0x7FFF, 0x8000, 0xFFFE, 0xFFFF}) {
            Wire.writeU16(buf, 0, value);
            assertEquals(value, Wire.readU16(buf, 0));
        }
        for (var value : new int[]{0, 1, 0x7FFFFFFF, 0x80000000, 0xFFFFFFFE, 0xFFFFFFFF}) {
            Wire.writeU32(buf, 0, value);
            assertEquals(value, Wire.readU32(buf, 0));
        }
        for (var value : new long[]{
                0L, 1L, 0x7FFFFFFFFFFFFFFFL, 0x8000000000000000L, 0xFFFFFFFFFFFFFFFEL, 0xFFFFFFFFFFFFFFFFL}) {
            Wire.writeU64(buf, 0, value);
            assertEquals(value, Wire.readU64(buf, 0));
        }
    }

    @Test
    void writeU16TruncatesToLow16Bits() {
        // The Rust macro casts with "$n as u16", so higher bits are dropped.
        var buf = new byte[2];
        Wire.writeU16(buf, 0, 0x1CAFE);
        assertEquals(0xCAFE, Wire.readU16(buf, 0));
        Wire.writeU16(buf, 0, -1);
        assertEquals(0xFFFF, Wire.readU16(buf, 0));
    }
}
