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

package com.github.auties00.sctp.packet;

import com.github.auties00.sctp.packet.chunk.CookieAckChunk;
import com.github.auties00.sctp.packet.chunk.ShutdownAckChunk;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that building a packet allocates the packet alone: no scratch of the maximum packet
 * size, and no copy of it.
 */
class SctpPacketBuilderAllocationTest {
    private static final int MAX_PACKET_SIZE = 1200;

    private static byte[] smallPacket() {
        return SctpPacket.builder(0x01020304, 5000, 5000, MAX_PACKET_SIZE)
                .add(new CookieAckChunk())
                .add(new ShutdownAckChunk())
                .build();
    }

    @Test
    void buildsAnExactArray() {
        var packet = smallPacket();
        assertEquals(SctpPacket.COMMON_HEADER_SIZE + 8, packet.length);
        var builder = SctpPacket.builder(0x01020304, 5000, 5000, MAX_PACKET_SIZE);
        builder.add(new CookieAckChunk()).add(new ShutdownAckChunk());
        assertArrayEquals(packet, builder.build());
        assertTrue(builder.isEmpty(), "build resets the builder");
        assertArrayEquals(packet, builder.add(new CookieAckChunk()).add(new ShutdownAckChunk()).build(),
                "a reused builder produces the same packet");
        assertEquals(0, builder.build().length);
    }

    @Test
    void allocatesFarLessThanTheMaximumPacketSize() {
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        for (var i = 0; i < 20_000; i++) {
            smallPacket();
        }
        var rounds = 1_000;
        var before = threads.getCurrentThreadAllocatedBytes();
        for (var i = 0; i < rounds; i++) {
            smallPacket();
        }
        var perPacket = (threads.getCurrentThreadAllocatedBytes() - before) / rounds;
        assertTrue(perPacket < MAX_PACKET_SIZE / 2,
                "a 20-byte packet allocated " + perPacket + " bytes to build");
    }
}
