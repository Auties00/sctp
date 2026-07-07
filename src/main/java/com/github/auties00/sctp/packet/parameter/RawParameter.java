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

package com.github.auties00.sctp.packet.parameter;

import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.packet.Wire;

import java.util.Arrays;
import com.github.auties00.sctp.packet.ChunkParseException;
import com.github.auties00.sctp.packet.cause.ErrorCause;
import com.github.auties00.sctp.packet.Tlv;

/**
 * Represents the raw optional/variable-length parameter format, as defined in
 * <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.2.1">RFC 9260, section
 * 3.2.1</a>.
 *
 * <pre>
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * |        Parameter Type         |       Parameter Length        |
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * \                                                               \
 * /                        Parameter Value                        /
 * \                                                               \
 * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
 * </pre>
 *
 * <p>This record is a <em>view</em> over the packet buffer: it references {@code source} between
 * {@code valueOffset} and {@code valueOffset + valueLength} (the parameter value, without TLV
 * header or padding) without copying it. The view is only valid while the packet is being parsed
 * (callers of {@code handleInput} may reuse their buffer afterwards), so leaf parsers must copy
 * (via {@link #copyValueRange(int, int)}) any bytes they retain past {@code parse} and must never
 * store {@code source} itself. Error causes share this frame format, so {@link ErrorCause} parsing
 * uses this type as well.
 *
 * @param type        the parameter type, an unsigned 16-bit value in the range {@code [0, 65535]}
 * @param source      the buffer the parameter was read from, holding the parameter value
 * @param valueOffset the position in {@code source} of the first byte of the parameter value
 * @param valueLength the length of the parameter value, in bytes, without TLV header or padding
 */
public record RawParameter(int type, byte[] source, int valueOffset, int valueLength) {
    /**
     * The result of reading a raw parameter, paired with the position of the first byte after
     * the parameter (and its padding).
     *
     * @param parameter  the parameter that was read
     * @param nextOffset the offset of the first byte that was not consumed when reading the
     *                   parameter
     */
    public record ParseResult(RawParameter parameter, int nextOffset) {
    }

    /**
     * Reads a parameter from {@code bytes}, starting at {@code offset} and bounded by the end of
     * the buffer.
     *
     * @param bytes  the buffer to read from
     * @param offset the position of the first byte of the parameter header
     * @return the raw parameter and the offset of the first unconsumed byte
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             buffer is too small for a TLV header, or if the length field is
     *                             smaller than the TLV header or larger than the available data
     */
    public static ParseResult fromBytes(byte[] bytes, int offset) throws ChunkParseException {
        return fromBytes(bytes, offset, bytes.length);
    }

    /**
     * Reads a parameter from {@code bytes}, starting at {@code offset} and bounded by the
     * exclusive limit {@code end}. No bytes are copied.
     *
     * @param bytes  the buffer to read from
     * @param offset the position of the first byte of the parameter header
     * @param end    the exclusive offset of the first byte that must not be read
     * @return the raw parameter and the offset of the first unconsumed byte
     * @throws ChunkParseException with kind {@link ChunkParseException.Kind#INVALID_LENGTH} if the
     *                             window is too small for a TLV header, or if the length field is
     *                             smaller than the TLV header or larger than the available data
     */
    public static ParseResult fromBytes(byte[] bytes, int offset, int end) throws ChunkParseException {
        if (end - offset < Parameter.PARAMETER_HEADER_SIZE) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var type = Wire.readU16(bytes, offset);
        var length = Wire.readU16(bytes, offset + 2);
        if (length < Tlv.TLV_HEADER_SIZE || length > end - offset) {
            throw new ChunkParseException(ChunkParseException.Kind.INVALID_LENGTH);
        }

        var paddedLength = SctpMath.roundUpTo4(length);
        var endOffset = offset + Math.min(paddedLength, end - offset);

        var parameter = new RawParameter(
                type,
                bytes,
                offset + Parameter.PARAMETER_HEADER_SIZE,
                length - Parameter.PARAMETER_HEADER_SIZE);
        return new ParseResult(parameter, endOffset);
    }

    /**
     * Reads a big-endian unsigned 16-bit integer from the parameter value.
     *
     * @param offset the position of the first (most significant) byte, relative to the start of
     *               the parameter value
     * @return the value, in the range {@code [0, 0xFFFF]}
     */
    public int readU16(int offset) {
        return Wire.readU16(source, valueOffset + offset);
    }

    /**
     * Reads a big-endian unsigned 32-bit integer from the parameter value.
     *
     * @param offset the position of the first (most significant) byte, relative to the start of
     *               the parameter value
     * @return the value, as raw u32 bits
     */
    public int readU32(int offset) {
        return Wire.readU32(source, valueOffset + offset);
    }

    /**
     * Copies a range of the parameter value into a freshly allocated array. This is the one
     * sanctioned way for a leaf parser to keep parameter-value bytes past parsing.
     *
     * @param from the position of the first byte to copy, relative to the start of the parameter
     *             value
     * @param to   the exclusive position of the first byte not to copy, relative to the start of
     *             the parameter value
     * @return the copied bytes
     */
    public byte[] copyValueRange(int from, int to) {
        return Arrays.copyOfRange(source, valueOffset + from, valueOffset + to);
    }
}
