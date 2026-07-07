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

import com.github.auties00.sctp.packet.Wire;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Tlv;

/**
 * Enumerating all supported (and unknown) chunks.
 *
 * <p>Each permitted implementation exposes a {@code TYPE} constant and a static
 * {@code parse(RawChunk)} factory.
 */
public sealed interface Chunk extends Tlv
        permits DataChunk, InitChunk, InitAckChunk, SackChunk, HeartbeatRequestChunk,
        HeartbeatAckChunk, AbortChunk, ShutdownChunk, ShutdownAckChunk, ErrorChunk,
        CookieEchoChunk, CookieAckChunk, ShutdownCompleteChunk, ReConfigChunk, ForwardTsnChunk,
        IDataChunk, IForwardTsnChunk, UnknownChunk {

    /**
     * Writes a chunk header with the provided arguments and returns the offset of the remaining
     * part of the chunk (its value) that may be filled in by the caller with additional data.
     *
     * @param type      the chunk type; the low 8 bits are used
     * @param flags     the chunk flags; the low 8 bits are used
     * @param valueSize the size of the chunk value that follows the header, in bytes
     * @param output    the buffer to write to; must have at least
     *                  {@code TLV_HEADER_SIZE + valueSize} bytes available at {@code offset}
     * @param offset    the position of the first byte of the chunk header
     * @return the offset of the first byte of the chunk value
     */
    static int writeChunkHeader(int type, int flags, int valueSize, byte[] output, int offset) {
        var serializedSize = Tlv.TLV_HEADER_SIZE + valueSize;
        assert output.length - offset >= serializedSize;
        output[offset] = (byte) type;
        output[offset + 1] = (byte) flags;
        Wire.writeU16(output, offset + 2, serializedSize);
        return offset + Tlv.TLV_HEADER_SIZE;
    }

    /**
     * Discriminates a raw chunk into a fully parsed one. Chunks of an unrecognized type are
     * preserved as {@link UnknownChunk}; how to react to them (based on the high bits of the type)
     * is the caller's responsibility.
     *
     * @param raw the raw chunk to discriminate
     * @return the parsed chunk
     * @throws ChunkParseException if the specific chunk type rejects the raw chunk
     */
    static Chunk parse(RawChunk raw) throws ChunkParseException {
        return switch (raw.type()) {
            case DataChunk.TYPE -> DataChunk.parse(raw);
            case InitChunk.TYPE -> InitChunk.parse(raw);
            case InitAckChunk.TYPE -> InitAckChunk.parse(raw);
            case SackChunk.TYPE -> SackChunk.parse(raw);
            case HeartbeatRequestChunk.TYPE -> HeartbeatRequestChunk.parse(raw);
            case HeartbeatAckChunk.TYPE -> HeartbeatAckChunk.parse(raw);
            case AbortChunk.TYPE -> AbortChunk.parse(raw);
            case ShutdownChunk.TYPE -> ShutdownChunk.parse(raw);
            case ShutdownAckChunk.TYPE -> ShutdownAckChunk.parse(raw);
            case ErrorChunk.TYPE -> ErrorChunk.parse(raw);
            case CookieEchoChunk.TYPE -> CookieEchoChunk.parse(raw);
            case CookieAckChunk.TYPE -> CookieAckChunk.parse(raw);
            case ShutdownCompleteChunk.TYPE -> ShutdownCompleteChunk.parse(raw);
            case ReConfigChunk.TYPE -> ReConfigChunk.parse(raw);
            case ForwardTsnChunk.TYPE -> ForwardTsnChunk.parse(raw);
            case IDataChunk.TYPE -> IDataChunk.parse(raw);
            case IForwardTsnChunk.TYPE -> IForwardTsnChunk.parse(raw);
            default -> UnknownChunk.parse(raw);
        };
    }
}
