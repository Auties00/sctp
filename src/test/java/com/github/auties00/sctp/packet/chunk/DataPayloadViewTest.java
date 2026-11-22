package com.github.auties00.sctp.packet.chunk;

import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.DataFragment;
import com.github.auties00.sctp.sequence.FragmentSequenceNumber;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.SplittableRandom;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The user data of a parsed DATA or I-DATA chunk that fills most of a packet the socket owns is a
 * view of it,
 * smaller user data is copied so it never pins a large packet, and
 * a fragment whose payload is a range of a larger array serializes exactly that range; a fuzz
 * pass checks both over random chunks at random offsets, and that random bytes never yield a
 * view outside the packet.
 */
class DataPayloadViewTest {
    private static DataFragment fragment(byte[] array, int offset, int length, boolean beginning) {
        return new DataFragment(
                StreamKey.ordered(new StreamId(3)),
                new StreamSequenceNumber(7),
                new MessageId(11),
                new FragmentSequenceNumber(beginning ? 0 : 2),
                new PayloadProtocolId(53),
                array,
                offset,
                length,
                beginning,
                true);
    }

    @Test
    void dataChunkKeepsAViewOfThePacket() throws ChunkParseException {
        var user = new byte[100];
        user[0] = 1;
        var chunk = new DataChunk(new TransmissionSequenceNumber(9), fragment(user, 0, user.length, true));
        var packet = new byte[8 + chunk.serializedSize()];
        chunk.serializeTo(packet, 8);
        var parsed = DataChunk.parse(RawChunk.fromBytes(packet, 8, true).chunk());
        assertSame(packet, parsed.data().payload(), "the user data was copied out of the packet");
        assertEquals(8 + 4 + 12, parsed.data().payloadOffset());
        assertEquals(100, parsed.data().payloadLength());
        assertArrayEquals(user, parsed.data().payloadBytes());
    }

    @Test
    void iDataChunkKeepsAViewOfThePacket() throws ChunkParseException {
        var user = new byte[100];
        user[99] = 5;
        var chunk = new IDataChunk(new TransmissionSequenceNumber(9), fragment(user, 0, user.length, true));
        var packet = new byte[4 + chunk.serializedSize()];
        chunk.serializeTo(packet, 4);
        var parsed = IDataChunk.parse(RawChunk.fromBytes(packet, 4, true).chunk());
        assertSame(packet, parsed.data().payload(), "the user data was copied out of the packet");
        assertEquals(4 + 4 + 16, parsed.data().payloadOffset());
        assertArrayEquals(user, parsed.data().payloadBytes());
    }

    @Test
    void copiesUserDataThatFillsLessThanHalfThePacket() throws ChunkParseException {
        // A small chunk kept for reassembly or delivered must not pin a large packet, or a peer could
        // hold far more memory than its receive window accounts for
        var chunk = new DataChunk(new TransmissionSequenceNumber(9), fragment(new byte[]{1, 2, 3}, 0, 3, true));
        var packet = new byte[1200];
        chunk.serializeTo(packet, 0);
        var parsed = DataChunk.parse(RawChunk.fromBytes(packet, 0, true).chunk());
        assertEquals(3, parsed.data().payload().length);
        assertEquals(0, parsed.data().payloadOffset());
        assertArrayEquals(new byte[]{1, 2, 3}, parsed.data().payloadBytes());
        var interleaved = new IDataChunk(new TransmissionSequenceNumber(9), fragment(new byte[]{4}, 0, 1, true));
        interleaved.serializeTo(packet, 0);
        var parsedInterleaved = IDataChunk.parse(RawChunk.fromBytes(packet, 0, true).chunk());
        assertEquals(1, parsedInterleaved.data().payload().length);
    }

    @Test
    void fuzzRoundTripsRangesOfLargerArrays() throws ChunkParseException {
        var random = new SplittableRandom(0xDA7AL);
        for (var i = 0; i < 20_000; i++) {
            var array = new byte[random.nextInt(1, 600)];
            random.nextBytes(array);
            var offset = random.nextInt(array.length);
            var length = random.nextInt(1, array.length - offset + 1);
            var expected = Arrays.copyOfRange(array, offset, offset + length);
            var beginning = random.nextBoolean();
            var data = fragment(array, offset, length, beginning);
            var interleaved = random.nextBoolean();
            Chunk chunk = interleaved
                    ? new IDataChunk(new TransmissionSequenceNumber(i), data)
                    : new DataChunk(new TransmissionSequenceNumber(i), data);
            var before = random.nextInt(0, 32);
            var packet = new byte[before + chunk.serializedSize() + random.nextInt(0, 32)];
            random.nextBytes(packet);
            chunk.serializeTo(packet, before);
            var raw = RawChunk.fromBytes(packet, before, true).chunk();
            var parsed = interleaved ? IDataChunk.parse(raw).data() : DataChunk.parse(raw).data();
            assertArrayEquals(expected, parsed.payloadBytes(), "iteration " + i);
            if (2L * length >= packet.length) {
                assertSame(packet, parsed.payload(), "iteration " + i);
            } else {
                assertEquals(length, parsed.payload().length, "iteration " + i);
            }

            // Serializing the view writes the same chunk again
            Chunk again = interleaved
                    ? new IDataChunk(new TransmissionSequenceNumber(i), parsed)
                    : new DataChunk(new TransmissionSequenceNumber(i), parsed);
            var copy = new byte[again.serializedSize()];
            again.serializeTo(copy, 0);
            assertArrayEquals(Arrays.copyOfRange(packet, before, before + copy.length), copy, "iteration " + i);
        }
    }

    @Test
    void fuzzRandomBytesNeverViewOutsideThePacket() {
        var random = new SplittableRandom(0xBADL);
        for (var i = 0; i < 50_000; i++) {
            var packet = new byte[random.nextInt(4, 64)];
            random.nextBytes(packet);
            var type = random.nextBoolean() ? DataChunk.TYPE : IDataChunk.TYPE;
            packet[0] = (byte) type;
            // A length the packet can hold, so the chunk reaches the DATA and I-DATA parsers
            var length = random.nextInt(4, packet.length + 1);
            packet[2] = (byte) (length >>> 8);
            packet[3] = (byte) length;
            try {
                var raw = RawChunk.fromBytes(packet, 0, true).chunk();
                var data = type == DataChunk.TYPE ? DataChunk.parse(raw).data() : IDataChunk.parse(raw).data();
                assertTrue(data.payloadOffset() >= 0
                        && data.payloadOffset() + data.payloadLength() <= packet.length, "iteration " + i);
                assertEquals(length - (type == DataChunk.TYPE ? 16 : 20), data.payloadLength(), "iteration " + i);
            } catch (ChunkParseException _) {
                // Too short for the chunk's own header: refused, as it must be
            }
        }
    }
}
