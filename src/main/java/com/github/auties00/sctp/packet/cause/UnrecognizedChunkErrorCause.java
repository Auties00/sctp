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

package com.github.auties00.sctp.packet.cause;

import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.RawParameter;

/**
 * Unrecognized Chunk Type error cause
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.3.10.6">RFC 9260,
 * section 3.3.10.6</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |        Cause Code = 6         |         Cause Length          |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * /                      Unrecognized Chunk                       /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * @param chunk the raw bytes of the unrecognized chunk, including its TLV header
 */
public record UnrecognizedChunkErrorCause(byte[] chunk) implements ErrorCause {
    /**
     * The cause code of this error cause.
     */
    public static final int TYPE = 6;

    /**
     * Parses a raw parameter into this error cause.
     *
     * @param raw the raw parameter to parse
     * @return the parsed error cause
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_TYPE} if the
     *                             raw parameter is not an Unrecognized Chunk Type error cause
     */
    public static UnrecognizedChunkErrorCause parse(RawParameter raw) throws ChunkParseException {
        if (raw.type() != TYPE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_TYPE);
        }

        return new UnrecognizedChunkErrorCause(raw.copyValueRange(0, raw.valueLength()));
    }

    @Override
    public void serializeTo(byte[] output, int offset) {
        var valueOffset = Parameter.writeParameterHeader(TYPE, valueSize(), output, offset);
        System.arraycopy(chunk, 0, output, valueOffset, chunk.length);
    }

    @Override
    public int valueSize() {
        return chunk.length;
    }

    /**
     * Returns the display string of this error cause.
     *
     * @return the display string
     */
    @Override
    public String toString() {
        return "Unrecognized Chunk Type";
    }
}
