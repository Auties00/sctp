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

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.cause.UnrecognizedChunkErrorCause;

class ErrorChunkTest {
    @Test
    void initFromCapture() throws ChunkParseException {
        // ERROR chunk
        //    Chunk type: ERROR (9)
        //    Chunk flags: 0x00
        //    Chunk length: 12
        //    Unrecognized chunk type cause (Type: 73 (unknown))
        var bytes = new byte[]{0x09, 0x00, 0x00, 0x0c, 0x00, 0x06, 0x00, 0x08, 0x49, 0x00, 0x00, 0x04};
        var error = ErrorChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
        assertEquals(1, error.errorCauses().size());
        var cause = assertInstanceOf(UnrecognizedChunkErrorCause.class, error.errorCauses().get(0));
        assertArrayEquals(new byte[]{73, 0, 0, 4}, cause.chunk());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new ErrorChunk(List.of(new UnrecognizedChunkErrorCause(new byte[]{1, 2, 3, 4})));

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);
        var parsed = ErrorChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());
        var cause = assertInstanceOf(UnrecognizedChunkErrorCause.class, parsed.errorCauses().get(0));
        assertArrayEquals(new byte[]{1, 2, 3, 4}, cause.chunk());
    }
}
