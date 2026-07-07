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
import com.github.auties00.sctp.packet.ChunkParseException;

class SackChunkTest {
    @Test
    void fromCapture() throws ChunkParseException {
        final byte[] bytes = {
                0x03, 0x00, 0x00, 0x1c, 0x36, (byte) 0x9d, (byte) 0xd0, 0x0b, 0x00, 0x01, (byte) 0xed, 0x73, 0x00, 0x02,
                0x00, 0x01, 0x00, 0x02, 0x00, 0x06, 0x00, 0x08, 0x00, 0x08, 0x36, (byte) 0x9d, (byte) 0xd0, 0x11,
        };
        var c = SackChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());

        var cumAckTsn = 916312075;
        assertEquals(new TransmissionSequenceNumber(cumAckTsn), c.cumulativeTsnAck());
        assertEquals(126323, c.aRwnd());
        assertEquals(2, c.gapAckBlocks().size());
        assertEquals((916312077 - cumAckTsn) & 0xFFFF, c.gapAckBlocks().get(0).start());
        assertEquals((916312081 - cumAckTsn) & 0xFFFF, c.gapAckBlocks().get(0).end());
        assertEquals((916312083 - cumAckTsn) & 0xFFFF, c.gapAckBlocks().get(1).start());
        assertEquals((916312083 - cumAckTsn) & 0xFFFF, c.gapAckBlocks().get(1).end());
        assertEquals(1, c.duplicateTsns().size());
        assertEquals(new TransmissionSequenceNumber(916312081), c.duplicateTsns().get(0));
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new SackChunk(
                new TransmissionSequenceNumber(123),
                456,
                List.of(new SackChunk.GapAckBlock(2, 3)),
                List.of(new TransmissionSequenceNumber(1), new TransmissionSequenceNumber(2), new TransmissionSequenceNumber(3)));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);

        var deserialized = SackChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());

        assertEquals(new TransmissionSequenceNumber(123), deserialized.cumulativeTsnAck());
        assertEquals(456, deserialized.aRwnd());
        assertEquals(1, deserialized.gapAckBlocks().size());
        assertEquals(2, deserialized.gapAckBlocks().get(0).start());
        assertEquals(3, deserialized.gapAckBlocks().get(0).end());
        assertEquals(3, deserialized.duplicateTsns().size());
        assertEquals(new TransmissionSequenceNumber(1), deserialized.duplicateTsns().get(0));
        assertEquals(new TransmissionSequenceNumber(2), deserialized.duplicateTsns().get(1));
        assertEquals(new TransmissionSequenceNumber(3), deserialized.duplicateTsns().get(2));
    }
}
