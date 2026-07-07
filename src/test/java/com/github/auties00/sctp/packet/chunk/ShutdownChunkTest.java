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

import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.github.auties00.sctp.packet.ChunkParseException;

class ShutdownChunkTest {
    @Test
    void fromCapture() throws ChunkParseException {
        // SHUTDOWN chunk (Cumulative TSN ack: 101831101)
        //  Chunk type: SHUTDOWN (7)
        //  Chunk flags: 0x00
        //  Chunk length: 8
        //  Cumulative TSN Ack: 101831101
        var bytes = new byte[]{0x07, 0x00, 0x00, 0x08, 0x06, 0x11, (byte) 0xd1, (byte) 0xbd};
        var c = ShutdownChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(new TransmissionSequenceNumber(101831101), c.cumulativeTsnAck());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new ShutdownChunk(new TransmissionSequenceNumber(12345678));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = ShutdownChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());

        assertEquals(new TransmissionSequenceNumber(12345678), deserialized.cumulativeTsnAck());
        assertEquals("SHUTDOWN cumulative_tsn_ack=12345678", deserialized.toString());
    }
}
