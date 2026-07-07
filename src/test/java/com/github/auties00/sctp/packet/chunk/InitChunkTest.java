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

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.ForwardTsnSupportedParameter;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.SupportedExtensionsParameter;

class InitChunkTest {
    @Test
    void initFromCapture() throws ChunkParseException {
        final var bytes = new byte[]{
                0x01, 0x00, 0x00, 0x5a, (byte) 0xde, 0x7a, 0x16, (byte) 0x90, 0x00, 0x02, 0x00, 0x00, 0x03, (byte) 0xe8,
                0x03, (byte) 0xe8, 0x25, 0x0d, 0x37, (byte) 0xe8, (byte) 0x80, 0x00, 0x00, 0x04, (byte) 0xc0, 0x00, 0x00, 0x04,
                (byte) 0x80, 0x08, 0x00, 0x09, (byte) 0xc0, 0x0f, (byte) 0xc1, (byte) 0x80, (byte) 0x82, 0x00, 0x00, 0x00, (byte) 0x80, 0x02,
                0x00, 0x24, (byte) 0xab, 0x31, 0x44, 0x62, 0x12, 0x1a, 0x15, 0x13, (byte) 0xfd, 0x5a, 0x5f, 0x69,
                (byte) 0xef, (byte) 0xaa, 0x06, (byte) 0xe9, (byte) 0xab, (byte) 0xd7, 0x48, (byte) 0xcc, 0x3b, (byte) 0xd1, 0x4b, 0x60, (byte) 0xed, 0x7f,
                (byte) 0xa6, 0x44, (byte) 0xce, 0x4d, (byte) 0xd2, (byte) 0xad, (byte) 0x80, 0x04, 0x00, 0x06, 0x00, 0x01, 0x00, 0x00,
                (byte) 0x80, 0x03, 0x00, 0x06, (byte) 0x80, (byte) 0xc1, 0x00, 0x00,
        };
        var c = InitChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());

        assertEquals(0xde7a1690, c.initiateTag());
        assertEquals(131072, c.aRwnd());
        assertEquals(1000, c.nbrOutboundStreams());
        assertEquals(1000, c.nbrInboundStreams());
        assertEquals(new TransmissionSequenceNumber(621623272), c.initialTsn());
        assertEquals(6, c.parameters().size());
        assertInstanceOf(ForwardTsnSupportedParameter.class, c.parameters().get(1));
        assertInstanceOf(SupportedExtensionsParameter.class, c.parameters().get(2));
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var parameters = List.<Parameter>of(
                new ForwardTsnSupportedParameter(),
                new SupportedExtensionsParameter(new byte[]{1, 2}));

        var chunk = new InitChunk(123, 456, 65535, 65534, new TransmissionSequenceNumber(789), parameters);

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = InitChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());

        assertEquals(123, deserialized.initiateTag());
        assertEquals(456, deserialized.aRwnd());
        assertEquals(65535, deserialized.nbrOutboundStreams());
        assertEquals(65534, deserialized.nbrInboundStreams());
        assertEquals(new TransmissionSequenceNumber(789), deserialized.initialTsn());
        assertEquals(2, deserialized.parameters().size());
    }
}
