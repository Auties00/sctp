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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.packet;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Tests the CRC-32C behavior of the packet codec through {@link SctpPacket#crc32c(byte[], int,
 * int)}, the checksum digest that {@code SctpPacket.fromBytes} and {@code SctpPacket.Builder.build}
 * perform.
 */
class Crc32cTest {
    // CRC-32C polynomial in reversed bit order.
    private static final int CRC32C_POLY = 0x82F63B78;

    // The single-byte lookup table of the upstream slicing-by-8 implementation (its table 0). The
    // Java implementation uses java.util.zip.CRC32C and has no tables, so the table-derived
    // assertions regenerate it here with the same algorithm.
    private static int[] generateTable0() {
        var table = new int[256];
        for (var i = 0; i < 256; i++) {
            var crc = i;
            for (var j = 0; j < 8; j++) {
                if ((crc & 1) != 0) {
                    crc = (crc >>> 1) ^ CRC32C_POLY;
                } else {
                    crc >>>= 1;
                }
            }
            table[i] = crc;
        }
        return table;
    }

    // See <https://datatracker.ietf.org/doc/html/rfc9260#appendix-A>.
    private static int referenceCrc32c(byte[] data) {
        var table = generateTable0();
        var crc = 0xffffffff;
        for (var b : data) {
            crc = (crc >>> 8) ^ table[(crc ^ (b & 0xff)) & 0xff];
        }
        return ~crc;
    }

    @Test
    void testCrc32cEmpty() {
        assertEquals(0x00000000, SctpPacket.crc32c(new byte[0], 0, 0));
    }

    @Test
    void testTable0() {
        // See the table at <https://datatracker.ietf.org/doc/html/rfc9260#appendix-A>.
        var table = generateTable0();
        assertEquals(0x00000000, table[0]);
        assertEquals(0xf26b8303, table[1]);
        assertEquals(0xad7d5351, table[255]);
    }

    @Test
    void testCrc32cVectors() {
        // Standard test vectors for CRC32c (Castagnoli)
        // Check "123456789"
        var data = "123456789".getBytes(StandardCharsets.US_ASCII);
        assertEquals(0xe3069283, SctpPacket.crc32c(data, 0, data.length));

        // 4 bytes (less than 8)
        data = "1234".getBytes(StandardCharsets.US_ASCII);
        assertEquals(0xf63af4ee, SctpPacket.crc32c(data, 0, data.length));

        // 8 bytes (exactly one chunk)
        data = "12345678".getBytes(StandardCharsets.US_ASCII);
        assertEquals(0x6087809a, SctpPacket.crc32c(data, 0, data.length));
    }

    @Test
    void testVsReference() {
        // Test various lengths from 0 to 100
        for (var len = 0; len < 100; len++) {
            // Create deterministic "random" data
            var data = new byte[len];
            for (var i = 0; i < len; i++) {
                data[i] = (byte) (i * 17);
            }

            var refVal = referenceCrc32c(data);
            assertEquals(refVal, SctpPacket.crc32c(data, 0, data.length),
                    "Failed for length " + len);
        }

        // Test a larger buffer to ensure no issues with multiple chunks
        var data = new byte[1024];
        for (var i = 0; i < 1024; i++) {
            data[i] = (byte) (i * 13);
        }
        assertEquals(referenceCrc32c(data), SctpPacket.crc32c(data, 0, data.length));
    }
}
