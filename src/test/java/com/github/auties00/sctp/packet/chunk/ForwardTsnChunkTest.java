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

import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.SkippedStream;

class ForwardTsnChunkTest {
    @Test
    void fromCapture() throws ChunkParseException {
        // FORWARD_TSN chunk(Cumulative TSN: 1905748778)
        //     Chunk type: FORWARD_TSN (192)
        //     Chunk flags: 0x00
        //     Chunk length: 8
        //     New cumulative TSN: 1905748778
        final byte[] bytes = {(byte) 0xc0, 0x00, 0x00, 0x08, 0x71, (byte) 0x97, 0x6b, 0x2a};
        var c = ForwardTsnChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(new TransmissionSequenceNumber(1905748778), c.newCumulativeTsn());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new ForwardTsnChunk(
                new TransmissionSequenceNumber(123),
                List.of(
                        new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(23)),
                        new SkippedStream.ForwardTsn(new StreamId(42), new StreamSequenceNumber(99))));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = ForwardTsnChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());

        assertEquals(new TransmissionSequenceNumber(123), deserialized.newCumulativeTsn());
        assertEquals(2, deserialized.skippedStreams().size());
        assertEquals(
                new SkippedStream.ForwardTsn(new StreamId(1), new StreamSequenceNumber(23)),
                deserialized.skippedStreams().get(0));
        assertEquals(
                new SkippedStream.ForwardTsn(new StreamId(42), new StreamSequenceNumber(99)),
                deserialized.skippedStreams().get(1));

        assertEquals("FORWARD-TSN, new_cumulative_tsn=123", deserialized.toString());
    }
}
