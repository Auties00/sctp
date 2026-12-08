package com.github.auties00.sctp.packet;

import com.github.auties00.sctp.packet.chunk.UnknownChunk;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checks that a packet builder never grows past its maximum size: the limit was only an
 * assertion, so without {@code -ea} a chunk larger than the room left produced an oversized
 * packet, and with it the receive thread died on an {@link AssertionError}.
 */
class SctpPacketBuilderLimitTest {
    @Test
    void chunkThatDoesNotFitIsDropped() {
        var builder = SctpPacket.builder(1, 5000, 5000, 100);
        // 12 header bytes leave 88: an 84-byte value plus the 4-byte chunk header fits exactly
        var exact = new UnknownChunk(0xC9, 0, new byte[84]);
        var tooLarge = new UnknownChunk(0xC9, 0, new byte[85]);
        assertTrue(builder.fits(exact));
        assertFalse(builder.fits(tooLarge));
        builder.add(tooLarge);
        assertTrue(builder.isEmpty(), "a dropped chunk left the builder changed");

        builder.add(exact);
        assertEquals(0, builder.bytesRemaining());
        assertFalse(builder.fits(new UnknownChunk(0xC9, 0, new byte[0])));
        builder.add(new UnknownChunk(0xC9, 0, new byte[0]));
        var packet = builder.build();
        assertEquals(100, packet.length);
    }

    @Test
    void roomLeftInAPacketSmallerThanItsHeaderIsZero() {
        var builder = SctpPacket.builder(1, 5000, 5000, 8);
        assertEquals(0, builder.bytesRemaining());
        assertFalse(builder.fits(new UnknownChunk(0xC9, 0, new byte[0])));
        builder.add(new UnknownChunk(0xC9, 0, new byte[0]));
        assertTrue(builder.isEmpty());
    }

    @Test
    void maximumSizeBelowTheCommonHeaderLeavesNoRoom() {
        var builder = SctpPacket.builder(1, 5000, 5000, 8);
        assertEquals(0, builder.bytesRemaining());
        assertFalse(builder.fits(new UnknownChunk(0xC9, 0, new byte[0])));
    }
}
