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
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.OutgoingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.Parameter;

class ReConfigChunkTest {
    @Test
    void fromCapture() throws ChunkParseException {
        // RE_CONFIG chunk
        //     Chunk type: RE_CONFIG (130)
        //     Chunk flags: 0x00
        //     Chunk length: 22
        //     Outgoing SSN reset request parameter
        //         Parameter type: Outgoing SSN reset request (0x000d)
        //         Parameter length: 18
        //         Re-configuration request sequence number: 2270550051
        //         Re-configuration response sequence number: 1905748638
        //         Senders last assigned TSN: 2270550066
        //         Stream Identifier: 6
        //     Chunk padding: 0000
        final byte[] bytes = {
                (byte) 0x82, 0x00, 0x00, 0x16, 0x00, 0x0d, 0x00, 0x12, (byte) 0x87, 0x55, (byte) 0xd8, 0x23, 0x71, (byte) 0x97,
                0x6a, (byte) 0x9e, (byte) 0x87, 0x55, (byte) 0xd8, 0x32, 0x00, 0x06, 0x00, 0x00,
        };
        var chunk = ReConfigChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(1, chunk.parameters().size());
        var param = assertInstanceOf(OutgoingSsnResetRequestParameter.class, chunk.parameters().get(0));
        assertEquals((int) 2270550051L, param.requestSeqNbr());
        assertEquals((int) 1905748638L, param.responseSeqNbr());
        assertEquals(new TransmissionSequenceNumber((int) 2270550066L), param.senderLastAssignedTsn());
        assertEquals(List.of(new StreamId(6)), param.streams());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                123,
                456,
                new TransmissionSequenceNumber(789),
                List.of(new StreamId(42), new StreamId(43)))));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = ReConfigChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());
        var param = assertInstanceOf(OutgoingSsnResetRequestParameter.class, deserialized.parameters().get(0));
        assertEquals(123, param.requestSeqNbr());
        assertEquals(456, param.responseSeqNbr());
        assertEquals(new TransmissionSequenceNumber(789), param.senderLastAssignedTsn());
        assertEquals(List.of(new StreamId(42), new StreamId(43)), param.streams());
    }
}
