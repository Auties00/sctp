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

package com.github.auties00.sctp.packet;

import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.cause.ErrorCause;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.RawParameter;

import java.util.ArrayList;
import java.util.List;

/**
 * Serialization/deserialization methods on TLV data types (chunks, parameters and error causes)
 * that have the same framing, but handle metadata (type, flags etc) differently.
 *
 * <p>The upstream companion trait {@code AsSerializableTlv} is not ported: the sealed
 * {@link Chunk}, {@link Parameter} and {@link ErrorCause} interfaces extend this interface
 * directly, so the indirection becomes a plain method call.
 *
 * <p>Note that {@link #serializeTo(byte[], int)} writes exactly {@link #serializedSize()} bytes,
 * <em>unpadded</em>. Padding a TLV to a four-byte boundary is always the caller's responsibility.
 */
public interface Tlv {
    /**
     * Size of the Type-Length-Value header, used by chunks, parameters and error causes.
     */
    int TLV_HEADER_SIZE = 4;

    /**
     * Serializes this TLV object to {@code output}, starting at {@code offset}. Callers are
     * expected to call {@link #serializedSize()} prior to calling this method, to ensure that
     * {@code output} is large enough.
     *
     * @param output the buffer to write to
     * @param offset the position of the first byte of the TLV header
     */
    void serializeTo(byte[] output, int offset);

    /**
     * Returns how many bytes of value payload this TLV object has, which together with the TLV
     * header size becomes the full serialized size.
     *
     * @return the value payload size, in bytes
     */
    int valueSize();

    /**
     * Returns the number of bytes this TLV object serializes to.
     *
     * @return the full serialized size, in bytes
     */
    default int serializedSize() {
        return TLV_HEADER_SIZE + valueSize();
    }

    /**
     * Discriminates a raw TLV frame into a fully parsed leaf, the factory that
     * {@link #parseSequence(byte[], int, int, Parser)} applies to every frame it reads.
     *
     * @param <T> the parsed TLV type
     */
    @FunctionalInterface
    interface Parser<T extends Tlv> {
        /**
         * Parses a raw TLV frame into a leaf.
         *
         * @param raw the raw frame to parse
         * @return the parsed TLV
         * @throws ChunkParseException if the leaf type rejects the raw frame
         */
        T parse(RawParameter raw) throws ChunkParseException;
    }

    /**
     * Parses a sequence of TLVs (parameters or error causes, which share the raw parameter frame
     * format) by repeatedly reading a frame and applying the leaf {@code parser} to it.
     *
     * @param <T>    the TLV type
     * @param data   the buffer to read from
     * @param offset the position of the first byte of the first TLV
     * @param length the number of bytes available, starting at {@code offset}
     * @param parser the leaf factory applied to every raw frame
     * @return the parsed TLVs, in encounter order
     * @throws ChunkParseException if a TLV frame or a specific leaf fails to parse
     */
    static <T extends Tlv> List<T> parseSequence(byte[] data, int offset, int length,
                                                 Parser<? extends T> parser)
            throws ChunkParseException {
        var result = new ArrayList<T>(2);
        var remaining = offset;
        var end = offset + length;

        while (remaining < end) {
            var raw = RawParameter.fromBytes(data, remaining, end);
            result.add(parser.parse(raw.parameter()));
            remaining = raw.nextOffset();
        }
        return result;
    }

    /**
     * Returns the number of bytes a sequence of TLVs (parameters or error causes) serializes
     * to.
     *
     * <p>Note the padding asymmetry: the running size is rounded up to a four-byte boundary after
     * every element <em>except the last</em>. A trailing TLV is never padded by this layer.
     *
     * @param tlvs the TLVs to measure
     * @return the total serialized size, in bytes
     */
    static int sequenceSize(List<? extends Tlv> tlvs) {
        var size = 0;
        for (var idx = 0; idx < tlvs.size(); idx++) {
            size += tlvs.get(idx).serializedSize();
            if (idx != tlvs.size() - 1) {
                size = SctpMath.roundUpTo4(size);
            }
        }
        return size;
    }

    /**
     * Serializes a sequence of TLVs (parameters or error causes) to {@code output}. The write
     * position advances by the
     * padded size between elements; padding bytes are left untouched.
     *
     * @param tlvs   the TLVs to serialize
     * @param output the buffer to write to; callers are expected to size it with
     *               {@link #sequenceSize(List)}
     * @param offset the position of the first byte of the first TLV
     */
    static void serializeSequence(List<? extends Tlv> tlvs, byte[] output, int offset) {
        var position = offset;
        for (var tlv : tlvs) {
            var size = tlv.serializedSize();
            tlv.serializeTo(output, position);
            position += SctpMath.roundUpTo4(size);
        }
    }
}
