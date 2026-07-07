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

package com.github.auties00.sctp.packet.chunk;

import com.github.auties00.sctp.packet.ChunkParseException;

/**
 * Shutdown Acknowledgement (SHUTDOWN ACK) chunk
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.9">RFC 9260, section
 * 3.3.9</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |   Type = 8    |  Chunk Flags  |          Length = 4           |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 */
public record ShutdownAckChunk() implements Chunk {
    /**
     * The chunk type of this chunk.
     */
    public static final int TYPE = 8;

    /**
     * Parses a raw chunk into this type.
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw chunk has a different type, or with kind
     *                             {@link ChunkParseException.Kind#INVALID_LENGTH} if the chunk
     *                             value is not empty
     */
    public static ShutdownAckChunk parse(RawChunk raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }
        if (raw.valueLength() != 0) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }
        return new ShutdownAckChunk();
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        Chunk.writeChunkHeader(TYPE, 0, valueSize(), output, offset);
    }

    @Override
    public int valueSize() {
        return 0;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "SHUTDOWN-ACK";
    }
}
