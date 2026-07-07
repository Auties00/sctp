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

import static org.junit.jupiter.api.Assertions.assertEquals;
import com.github.auties00.sctp.packet.ChunkParseException;

class ShutdownCompleteChunkTest {
    @Test
    void initFromCapture() throws ChunkParseException {
        // SHUTDOWN_COMPLETE chunk
        //  Chunk type: SHUTDOWN_COMPLETE (14)
        //  Chunk flags: 0x00
        //  Chunk length: 4
        var bytes = new byte[]{0x0e, 0x00, 0x00, 0x04};
        ShutdownCompleteChunk.parse(RawChunk.fromBytes(bytes, 0).chunk());
    }

    @Test
    void serializeAndDeserialize() throws ChunkParseException {
        var chunk = new ShutdownCompleteChunk(true);

        var serialized = new byte[chunk.serializedSize()];
        chunk.serializeTo(serialized, 0);
        var deserialized = ShutdownCompleteChunk.parse(RawChunk.fromBytes(serialized, 0).chunk());
        assertEquals(chunk.tagReflected(), deserialized.tagReflected());
    }

    @Test
    void display() {
        var chunk = new ShutdownCompleteChunk(true);
        assertEquals("SHUTDOWN-COMPLETE, tag_reflected=true", chunk.toString());
    }
}
