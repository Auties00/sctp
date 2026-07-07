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
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.SkippedStream;

class IForwardTsnChunkTest {
    @Test
    void fromCapture() throws ChunkParseException {
        // I_FORWARD_TSN chunk(Cumulative TSN: 3094631148)
        //   Chunk type: I_FORWARD_TSN (194)
        //   Chunk flags: 0x00
        //   Chunk length: 16
        //   New cumulative TSN: 3094631148
        //   Stream identifier: 1
        //   Flags: 0x0000
        //   Message identifier: 2
        final byte[] bytes = {
                (byte) 0xc2, 0x00, 0x00, 0x10, (byte) 0xb8, 0x74, 0x52, (byte) 0xec, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00,
                0x00, 0x02,
        };
        var c = IForwardTsnChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(new TransmissionSequenceNumber((int) 3094631148L), c.newCumulativeTsn());
        assertEquals(
                List.of(new SkippedStream.IForwardTsn(StreamKey.ordered(new StreamId(1)), new MessageId(2))),
                c.skippedStreams());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new IForwardTsnChunk(
                new TransmissionSequenceNumber(123),
                List.of(
                        new SkippedStream.IForwardTsn(StreamKey.unordered(new StreamId(1)), new MessageId(23)),
                        new SkippedStream.IForwardTsn(StreamKey.ordered(new StreamId(42)), new MessageId(99))));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = IForwardTsnChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());

        assertEquals(new TransmissionSequenceNumber(123), deserialized.newCumulativeTsn());
        assertEquals(2, deserialized.skippedStreams().size());
        assertEquals(
                new SkippedStream.IForwardTsn(StreamKey.unordered(new StreamId(1)), new MessageId(23)),
                deserialized.skippedStreams().get(0));
        assertEquals(
                new SkippedStream.IForwardTsn(StreamKey.ordered(new StreamId(42)), new MessageId(99)),
                deserialized.skippedStreams().get(1));

        assertEquals("I-FORWARD-TSN, new_cumulative_tsn=123", deserialized.toString());
    }
}
