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

import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.packet.Wire;

import java.util.Arrays;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.Tlv;

/**
 * Intermediate representation of a chunk for which the type hasn't been fully discriminated, see
 * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.2">RFC 9260, section 3.2</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |  Chunk Type   |  Chunk Flags  |         Chunk Length          |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                          Chunk Value                          /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>This record is a <em>view</em> over the packet buffer: it references {@code source} between
 * {@code valueOffset} and {@code valueOffset + valueLength} (the chunk value, without TLV header
 * or padding) without copying it. Unless the packet was handed over ({@code owned}), the view is
 * only valid while the packet is being parsed (callers of {@code handleInput} may reuse their
 * buffer afterwards), so leaf parsers must copy (via {@link #copyValueRange(int, int)}) any bytes
 * they retain past {@code parse}; only a range {@link #canRetain(int, int)} accepts may be
 * referenced in {@code source} instead.
 *
 * @param type        the chunk type, an unsigned 8-bit value in the range {@code [0, 255]}
 * @param flags       the chunk flags, an unsigned 8-bit value in the range {@code [0, 255]}
 * @param source      the buffer the chunk was read from, holding the chunk value
 * @param valueOffset the position in {@code source} of the first byte of the chunk value
 * @param valueLength the length of the chunk value, in bytes, without TLV header or padding
 * @param owned       whether {@code source} was handed over to the parser, which may then keep
 *                    references into it: nothing writes to or reuses the array afterwards
 */
public record RawChunk(int type, int flags, byte[] source, int valueOffset, int valueLength,
                       boolean owned) {
    /**
     * Creates a view over a packet the parser does not own.
     *
     * @param type        the chunk type
     * @param flags       the chunk flags
     * @param source      the buffer the chunk was read from
     * @param valueOffset the position in {@code source} of the first byte of the chunk value
     * @param valueLength the length of the chunk value
     */
    public RawChunk(int type, int flags, byte[] source, int valueOffset, int valueLength) {
        this(type, flags, source, valueOffset, valueLength, false);
    }

    /**
     * The result of reading a raw chunk, paired with the position of the first byte after the
     * chunk (and its padding).
     *
     * @param chunk      the chunk that was read
     * @param nextOffset the offset of the first byte that was not consumed when reading the chunk
     */
    public record ParseResult(RawChunk chunk, int nextOffset) {
    }

    /**
     * Reads a chunk from {@code bytes}, starting at {@code offset}, and returns a raw view over
     * the frame together with the offset of the remaining data that was not consumed when reading
     * this chunk. No bytes are copied.
     *
     * @param bytes  the buffer to read from
     * @param offset the position of the first byte of the chunk header
     * @return the raw chunk and the offset of the first unconsumed byte
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             buffer is too small for a TLV header, or if the length field is
     *                             smaller than the TLV header or larger than the available data
     */
    public static ParseResult fromBytes(byte[] bytes, int offset) throws ChunkParseException {
        return fromBytes(bytes, offset, false);
    }

    /**
     * Reads a chunk as {@link #fromBytes(byte[], int)} does, from a packet the caller may have
     * handed over.
     *
     * @param bytes  the buffer to read from
     * @param offset the position of the first byte of the chunk header
     * @param owned  whether {@code bytes} is handed over, see {@link #owned()}
     * @return the raw chunk and the offset of the first unconsumed byte
     * @throws ChunkParseException as {@link #fromBytes(byte[], int)} does
     */
    public static ParseResult fromBytes(byte[] bytes, int offset, boolean owned)
            throws ChunkParseException {
        return fromBytes(bytes, offset, bytes.length, owned);
    }

    /**
     * Reads a chunk as {@link #fromBytes(byte[], int, boolean)} does, from the bytes of
     * {@code bytes} before {@code end}: whatever follows {@code end} is not part of the packet.
     *
     * @param bytes  the buffer to read from
     * @param offset the position of the first byte of the chunk header
     * @param end    the exclusive end of the packet in {@code bytes}
     * @param owned  whether {@code bytes} is handed over, see {@link #owned()}
     * @return the raw chunk and the offset of the first unconsumed byte, at most {@code end}
     * @throws ChunkParseException as {@link #fromBytes(byte[], int)} does, measuring the available
     *                             data up to {@code end}
     */
    public static ParseResult fromBytes(byte[] bytes, int offset, int end, boolean owned)
            throws ChunkParseException {
        if (end - offset < Tlv.TLV_HEADER_SIZE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var length = Wire.readU16(bytes, offset + 2);
        if (length < Tlv.TLV_HEADER_SIZE || length > end - offset) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var paddedLength = SctpMath.roundUpTo4(length);
        var endOffset = offset + Math.min(paddedLength, end - offset);

        var chunk = new RawChunk(
                bytes[offset] & 0xFF,
                bytes[offset + 1] & 0xFF,
                bytes,
                offset + Tlv.TLV_HEADER_SIZE,
                length - Tlv.TLV_HEADER_SIZE,
                owned);
        return new ParseResult(chunk, endOffset);
    }

    /**
     * Reads an unsigned 8-bit integer from the chunk value.
     *
     * @param offset the position of the byte, relative to the start of the chunk value
     * @return the value, in the range {@code [0, 0xFF]}
     */
    public int readU8(int offset) {
        return source[valueOffset + offset] & 0xFF;
    }

    /**
     * Reads a big-endian unsigned 16-bit integer from the chunk value.
     *
     * @param offset the position of the first (most significant) byte, relative to the start of
     *               the chunk value
     * @return the value, in the range {@code [0, 0xFFFF]}
     */
    public int readU16(int offset) {
        return Wire.readU16(source, valueOffset + offset);
    }

    /**
     * Reads a big-endian unsigned 32-bit integer from the chunk value.
     *
     * @param offset the position of the first (most significant) byte, relative to the start of
     *               the chunk value
     * @return the value, as raw u32 bits
     */
    public int readU32(int offset) {
        return Wire.readU32(source, valueOffset + offset);
    }

    /**
     * Copies a range of the chunk value into a freshly allocated array. This is the one sanctioned
     * way for a leaf parser to keep chunk-value bytes past parsing.
     *
     * @param from the position of the first byte to copy, relative to the start of the chunk value
     * @param to   the exclusive position of the first byte not to copy, relative to the start of
     *             the chunk value
     * @return the copied bytes
     */
    public byte[] copyValueRange(int from, int to) {
        return Arrays.copyOfRange(source, valueOffset + from, valueOffset + to);
    }

    /**
     * Returns whether a leaf parser may keep a reference to a range of the chunk value in
     * {@link #source()} instead of copying it: the packet is owned, and the range is at least half
     * of it, so a retained range never pins a packet much larger than itself (a small chunk
     * bundled with others is copied).
     *
     * @param from the position of the first byte, relative to the start of the chunk value
     * @param to   the exclusive end, relative to the start of the chunk value
     * @return whether the range may be referenced
     */
    public boolean canRetain(int from, int to) {
        return owned && 2L * (to - from) >= source.length;
    }
}
