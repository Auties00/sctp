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
 * A chunk of an unrecognized type, preserved as-is: type, flags and value bytes pass through
 * parsing and serialization untouched.
 *
 * <p>How to react to an unknown chunk is the caller's responsibility, based on the two high bits
 * of the type, see <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.2">RFC 9260,
 * section 3.2</a>.
 *
 * @param type  the chunk type, an unsigned 8-bit value in the range {@code [0, 255]}
 * @param flags the chunk flags, an unsigned 8-bit value in the range {@code [0, 255]}
 * @param value the chunk value, without TLV header or padding
 */
public record UnknownChunk(int type, int flags, byte[] value) implements Chunk {
    /**
     * Parses a raw chunk into this type. Any raw chunk is accepted. The value bytes are copied
     * out of the packet buffer: an unknown chunk outlives the parse (it may be reported back in
     * an ERROR chunk).
     *
     * @param raw the raw chunk to parse
     * @return the parsed chunk
     * @throws ChunkParseException never; declared for uniformity with the other chunks
     */
    public static UnknownChunk parse(RawChunk raw) throws ChunkParseException {
        return new UnknownChunk(raw.type(), raw.flags(), raw.copyValueRange(0, raw.valueLength()));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Chunk.writeChunkHeader(type, flags, valueSize(), output, offset);
        System.arraycopy(value, 0, output, valueOffset, value.length);
    }

    @Override
    public int valueSize() {
        return value.length;
    }

    /**
     * Returns the display string of this chunk.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Unknown chunk, type=" + type;
    }
}
