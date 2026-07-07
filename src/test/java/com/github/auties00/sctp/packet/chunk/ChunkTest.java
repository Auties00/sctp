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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.packet.chunk;

import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.packet.Wire;
import org.junit.jupiter.api.Test;

import java.util.Arrays;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Tlv;

class ChunkTest {
    // A test chunk that has a single u32 in its header, following the common chunk header.
    private static final class TestChunk implements Tlv {
        private static final int TYPE = 0x42;

        private final int additionalData;

        private TestChunk(int additionalData) {
            this.additionalData = additionalData;
        }

        private static TestChunk parse(RawChunk raw) throws ChunkParseException {
            if (raw.type() != TYPE) {
                throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
            }
            if (raw.valueLength() != 4) {
                throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
            }

            return new TestChunk(raw.readU32(0));
        }

        @Override
        public void serializeTo(byte[] output, int offset) {
            var valueOffset = Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
            Wire.writeU32(output, valueOffset, additionalData);
        }

        @Override
        public int valueSize() {
            return 4;
        }
    }

    @Test
    void parseSuccess() throws ChunkParseException {
        var bytes = new byte[]{0x42, 0x00, 0x00, 0x08, 0x01, 0x02, 0x03, 0x04};
        var desc = RawChunk.fromBytes(bytes, 0).chunk();
        var parsed = TestChunk.parse(desc);
        assertEquals(0x01020304, parsed.additionalData);
    }

    @Test
    void serialize() {
        var chunk = new TestChunk(31337);
        assertEquals(8, chunk.serializedSize());
        var output = new byte[chunk.serializedSize()];
        chunk.serializeTo(output, 0);

        assertArrayEquals(new byte[]{0x42, 0x00, 0x00, 0x08, 0x00, 0x00, 0x7a, 0x69}, output);
    }

    @Test
    void parseInsufficientSize() {
        var bytes = new byte[]{0x42, 0x00, 0x00};
        var error = assertThrows(ChunkParseException.class, () -> RawChunk.fromBytes(bytes, 0));
        assertEquals(ChunkParseException.Kind.INVALID_LENGTH, error.kind());
    }

    @Test
    void parseInvalidType() throws ChunkParseException {
        var bytes = new byte[]{0x41, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00};
        var raw = RawChunk.fromBytes(bytes, 0).chunk();
        var error = assertThrows(ChunkParseException.class, () -> TestChunk.parse(raw));
        assertEquals(ChunkParseException.Kind.INVALID_TYPE, error.kind());
    }

    @Test
    void parseInvalidLength() throws ChunkParseException {
        var bytes = new byte[]{0x42, 0x00, 0x00, 0x05, 0x00, 0x00, 0x00, 0x00};
        var raw = RawChunk.fromBytes(bytes, 0).chunk();
        var error = assertThrows(ChunkParseException.class, () -> TestChunk.parse(raw));
        assertEquals(ChunkParseException.Kind.INVALID_LENGTH, error.kind());
    }

    @Test
    void parseMultipleChunks() throws ChunkParseException {
        // COOKIE_ACK chunk
        //     Chunk type: COOKIE_ACK (11)
        //     Chunk flags: 0x00
        //     Chunk length: 4
        // DATA chunk (ordered,
        //             complete segment,
        //             TSN: 3479146723,
        //             SID: 111,
        //             SSN: 0,
        //             PPID: 50,
        //             payload length: 41 bytes)
        //     Chunk type: DATA (0)
        //     Chunk flags: 0x03
        //     Chunk length: 57
        //     Transmission sequence number (absolute): 3479146723
        //     Stream identifier: 0x006f
        //     Stream sequence number: 0
        //     Payload protocol identifier: WebRTC Control (50)
        //     Chunk padding: 000000
        var bytes = new byte[]{
                0x0b, 0x00, 0x00, 0x04, 0x00, 0x03, 0x00, 0x39, (byte) 0xcf, 0x5f, (byte) 0x90, (byte) 0xe3, 0x00, 0x6f,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x32, 0x03, (byte) 0x82, 0x00, 0x00, 0x00, 0x00, (byte) 0x9c, 0x40,
                0x00, 0x0b, 0x00, 0x12, 0x63, 0x6f, 0x6c, 0x6c, 0x65, 0x63, 0x74, 0x69, 0x6f, 0x6e,
                0x73, 0x77, 0x65, 0x62, 0x72, 0x74, 0x63, 0x2d, 0x64, 0x61, 0x74, 0x61, 0x63, 0x68,
                0x61, 0x6e, 0x6e, 0x65, 0x6c, 0x00, 0x00, 0x00,
        };
        final var dataHeaderSize = 16;
        var result = RawChunk.fromBytes(bytes, 0);
        assertEquals(0x0b, result.chunk().type());
        assertEquals(0, result.chunk().valueLength());
        assertEquals(SctpMath.roundUpTo4(dataHeaderSize + 41), bytes.length - result.nextOffset());

        result = RawChunk.fromBytes(bytes, result.nextOffset());
        assertEquals(0x00, result.chunk().type());
        assertEquals(dataHeaderSize - Tlv.TLV_HEADER_SIZE + 41, result.chunk().valueLength());
        assertEquals(bytes.length, result.nextOffset());
    }

    @Test
    void serializeParsedChunks() throws ChunkParseException {
        // COOKIE_ACK chunk
        //     Chunk type: COOKIE_ACK (11)
        //     Chunk flags: 0x00
        //     Chunk length: 4
        // DATA chunk (ordered,
        //             complete segment,
        //             TSN: 3479146723,
        //             SID: 111,
        //             SSN: 0,
        //             PPID: 50,
        //             payload length: 41 bytes)
        //     Chunk type: DATA (0)
        //     Chunk flags: 0x03
        //     Chunk length: 57
        //     Transmission sequence number (absolute): 3479146723
        //     Stream identifier: 0x006f
        //     Stream sequence number: 0
        //     Payload protocol identifier: WebRTC Control (50)
        //     Chunk padding: 000000
        var bytes = new byte[]{
                0x0b, 0x00, 0x00, 0x04, 0x00, 0x03, 0x00, 0x39, (byte) 0xcf, 0x5f, (byte) 0x90, (byte) 0xe3, 0x00, 0x6f,
                0x00, 0x00, 0x00, 0x00, 0x00, 0x32, 0x03, (byte) 0x82, 0x00, 0x00, 0x00, 0x00, (byte) 0x9c, 0x40,
                0x00, 0x0b, 0x00, 0x12, 0x63, 0x6f, 0x6c, 0x6c, 0x65, 0x63, 0x74, 0x69, 0x6f, 0x6e,
                0x73, 0x77, 0x65, 0x62, 0x72, 0x74, 0x63, 0x2d, 0x64, 0x61, 0x74, 0x61, 0x63, 0x68,
                0x61, 0x6e, 0x6e, 0x65, 0x6c, 0x00, 0x00, 0x00,
        };
        var result = RawChunk.fromBytes(bytes, 0);
        var chunk = Chunk.parse(result.chunk());
        assertInstanceOf(CookieAckChunk.class, chunk);
        assertEquals(4, chunk.serializedSize());
        var data1 = new byte[4];
        chunk.serializeTo(data1, 0);
        assertArrayEquals(Arrays.copyOfRange(bytes, 0, 4), data1);

        result = RawChunk.fromBytes(bytes, result.nextOffset());
        var chunk2 = Chunk.parse(result.chunk());
        assertInstanceOf(DataChunk.class, chunk2);
        assertEquals(57, chunk2.serializedSize());
        var data2 = new byte[57];
        chunk2.serializeTo(data2, 0);
        assertArrayEquals(Arrays.copyOfRange(bytes, 4, 4 + 57), data2);
    }
}
