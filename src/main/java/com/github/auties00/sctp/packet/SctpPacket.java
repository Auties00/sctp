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

import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.ZeroChecksumMethod;
import com.github.auties00.sctp.packet.SctpMath;
import com.github.auties00.sctp.packet.Wire;
import com.github.auties00.sctp.jfr.PacketSentEvent;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32C;
import com.github.auties00.sctp.packet.chunk.Chunk;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.chunk.RawChunk;

/**
 * A parsed SCTP packet: the common header and the chunks it carries.
 *
 * <p>The {@code chunks} list is the mutable list produced while parsing; it is not defensively
 * copied.
 *
 * @param commonHeader the common header
 * @param chunks       the chunks carried by this packet
 */
public record SctpPacket(CommonHeader commonHeader, List<Chunk> chunks) {
    /**
     * The size of the SCTP common header, in bytes.
     */
    public static final int COMMON_HEADER_SIZE = 12;

    private static final System.Logger LOGGER = System.getLogger(SctpPacket.class.getName());

    private static final int CHUNK_TLV_SIZE = 4;

    /**
     * A sensible limit of how large packets that can be received. The real value is much lower, as
     * SCTP over DTLS over IPv6 (without fragmentation) usually brings the value down to a little
     * over 1000 bytes. This value is just to avoid malicious usage.
     */
    private static final int MAX_PACKET_SIZE = 65535;

    private static final byte[] FOUR_ZEROES = {0, 0, 0, 0};

    /**
     * SCTP common header
     *
     * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc9260#section-3.1">RFC 9260, section
     * 3.1</a>.
     *
     * <pre>
     * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
     * |      Source Port Number       |    Destination Port Number    |
     * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
     * |                       Verification Tag                        |
     * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
     * |                           Checksum                            |
     * +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
     * </pre>
     *
     * @param sourcePort      the source port number, an unsigned 16-bit value in the range
     *                        {@code [0, 65535]}
     * @param destinationPort the destination port number, an unsigned 16-bit value in the range
     *                        {@code [0, 65535]}
     * @param verificationTag the verification tag, as raw u32 bits
     * @param checksum        the checksum field, as raw u32 bits read big-endian off the wire.
     *                        Note that the field itself holds the CRC-32C value in little-endian
     *                        byte order (the upstream insertion quirk), so this value is the
     *                        byte-swapped CRC
     */
    public record CommonHeader(int sourcePort, int destinationPort, int verificationTag,
                               int checksum) {
    }

    /**
     * Creates a builder that serializes an SCTP packet.
     *
     * @param verificationTag the verification tag to write in the common header, as raw u32 bits
     * @param sourcePort      the source port number; the low 16 bits are used
     * @param destPort        the destination port number; the low 16 bits are used
     * @param maxPacketSize   the maximum packet size; as chunks are padded to four-byte
     *                        boundaries, it is rounded down to the nearest multiple of four
     * @return a new builder
     */
    public static Builder builder(int verificationTag, int sourcePort, int destPort,
                                  int maxPacketSize) {
        return new Builder(verificationTag, sourcePort, destPort, maxPacketSize);
    }

    /**
     * Parses a packet: validates its size, verifies its checksum (unless verification is disabled
     * or skipped per <a href="https://datatracker.ietf.org/doc/html/rfc9653">RFC 9653</a>
     * zero-checksum) and parses every carried chunk.
     *
     * <p>The checksum is computed over the first eight header bytes, four zero bytes in place of
     * the checksum field, and the rest of the packet. The computed CRC-32C is byte-swapped before
     * comparing it against the big-endian-read checksum field, because the field stores the CRC in
     * little-endian byte order (the upstream insertion quirk).
     *
     * @param data    the packet bytes
     * @param options the socket options controlling checksum verification
     * @return the parsed packet
     * @throws PacketParseException with kind
     *                              {@link PacketParseException.Kind#INVALID_PACKET_SIZE} if the
     *                              packet is smaller than a common header plus one chunk header or
     *                              larger than 65535 bytes, with kind
     *                              {@link PacketParseException.Kind#INVALID_CHECKSUM} if checksum
     *                              verification fails, or with kind
     *                              {@link PacketParseException.Kind#FAILED_PARSE_CHUNK} if a chunk
     *                              fails to parse
     */
    public static SctpPacket fromBytes(byte[] data, SctpOptions options)
            throws PacketParseException {
        return fromBytes(data, options, false);
    }

    /**
     * Parses a packet as {@link #fromBytes(byte[], SctpOptions)} does, from bytes the caller may
     * have handed over: the DATA and I-DATA chunks of an owned packet may then reference their
     * user data in {@code data} instead of copying it.
     *
     * @param data    the packet bytes
     * @param options the socket options controlling checksum verification
     * @param owned   whether {@code data} is handed over: nothing writes to or reuses it afterwards
     * @return the parsed packet
     * @throws PacketParseException as {@link #fromBytes(byte[], SctpOptions)} does
     */
    public static SctpPacket fromBytes(byte[] data, SctpOptions options, boolean owned)
            throws PacketParseException {
        return fromBytes(data, data.length, options, owned);
    }

    /**
     * Parses a packet as {@link #fromBytes(byte[], SctpOptions, boolean)} does, from the first
     * {@code length} bytes of {@code data}: whatever follows them is not part of the packet, so a
     * buffer that holds a packet followed by other bytes (the content type and padding of a DTLS
     * 1.3 record, say) is parsed without first copying the packet out of it.
     *
     * @param data    the buffer whose first {@code length} bytes are the packet
     * @param length  the packet length, at most {@code data.length}
     * @param options the socket options controlling checksum verification
     * @param owned   whether {@code data} is handed over: nothing writes to or reuses it afterwards
     * @return the parsed packet
     * @throws PacketParseException as {@link #fromBytes(byte[], SctpOptions)} does
     * @throws IndexOutOfBoundsException if {@code length} is negative or above {@code data.length}
     */
    public static SctpPacket fromBytes(byte[] data, int length, SctpOptions options, boolean owned)
            throws PacketParseException {
        java.util.Objects.checkFromIndexSize(0, length, data.length);
        if (!(length >= COMMON_HEADER_SIZE + CHUNK_TLV_SIZE
                && length <= MAX_PACKET_SIZE)) {
            throw new PacketParseException(PacketParseException.Kind.INVALID_PACKET_SIZE);
        }

        var commonHeader = new CommonHeader(
                Wire.readU16(data, 0),
                Wire.readU16(data, 2),
                Wire.readU32(data, 4),
                Wire.readU32(data, 8));

        if (options.disableChecksumVerification()
                || (options.zeroChecksumMethod() != ZeroChecksumMethod.NONE
                && commonHeader.checksum() == 0)) {
            // From <https://datatracker.ietf.org/doc/html/rfc9653#section-5.3-1>:
            //
            //   If an endpoint has sent the Zero Checksum Acceptable Chunk Parameter indicating the
            //   support of an alternate error detection method in an INIT or INIT ACK chunk, in
            //   addition to SCTP packets containing the correct CRC32c checksum value it MUST
            //   accept SCTP packets that have an incorrect checksum value of zero and that fulfill
            //   the requirements of the announced alternate error detection method used for this
            //   association.
        } else {
            // Verify the checksum. The checksum field must be zero when that's done.
            var crc = new CRC32C();
            crc.update(data, 0, 8);
            crc.update(FOUR_ZEROES, 0, FOUR_ZEROES.length);
            crc.update(data, COMMON_HEADER_SIZE, length - COMMON_HEADER_SIZE);
            var checksum = Integer.reverseBytes((int) crc.getValue());
            if (checksum != commonHeader.checksum()) {
                throw new PacketParseException(PacketParseException.Kind.INVALID_CHECKSUM);
            }
        }

        var chunks = new ArrayList<Chunk>(4);
        var offset = COMMON_HEADER_SIZE;

        while (offset < length) {
            try {
                var result = RawChunk.fromBytes(data, offset, length, owned);
                chunks.add(Chunk.parse(result.chunk()));
                offset = result.nextOffset();
            } catch (ChunkParseException exception) {
                throw new PacketParseException(exception);
            }
        }

        return new SctpPacket(commonHeader, chunks);
    }

    /**
     * Computes the CRC-32C (Castagnoli) checksum of {@code length} bytes of {@code data} starting
     * at {@code offset}, with the final XOR applied. This is the single-shot form of the digest
     * that packet parsing and building perform via {@link CRC32C}. The upstream hand-rolled
     * {@code Crc32c} is not ported; the JDK class implements the identical algorithm (reflected
     * Castagnoli polynomial, initial value {@code 0xFFFFFFFF}, final XOR) with hardware
     * acceleration.
     *
     * @param data   the buffer holding the bytes to digest
     * @param offset the position of the first byte to digest
     * @param length the number of bytes to digest
     * @return the checksum, as raw u32 bits; widen with {@link Integer#toUnsignedLong(int)} when a
     *         numeric value is needed
     */
    static int crc32c(byte[] data, int offset, int length) {
        var crc = new CRC32C();
        crc.update(data, offset, length);
        return (int) crc.getValue();
    }

    /**
     * Serializes SCTP packets: the common header plus every added chunk, padded to four-byte
     * boundaries with zeroes; the checksum is computed and written last, in {@link #build()}.
     *
     * <p>The builder only records the chunks and the logical packet size as they are added, and
     * serializes them in {@link #build()} straight into a new array of exactly the packet's size,
     * whose fresh contents are zero, so the padding bytes between chunks are zero-filled and
     * building a packet allocates that array alone rather than a scratch of the maximum packet
     * size plus a copy of it. The chunks are immutable, so serializing them later yields the
     * same bytes.
     */
    public static final class Builder {
        private static final byte[] EMPTY = new byte[0];
        private static final Chunk[] NO_CHUNKS = new Chunk[0];
        private static final int[] NO_OFFSETS = new int[0];

        private final int verificationTag;
        private final int sourcePort;
        private final int destPort;
        private final int maxPacketSize;
        private boolean writeChecksum;

        /**
         * The chunks added since the last build, in order; the first {@link #chunkCount} are set.
         */
        private Chunk[] chunks;

        /**
         * The offset of each added chunk in the packet.
         */
        private int[] offsets;

        /**
         * The packet size so far, the common header and the padding included; zero while empty.
         */
        private int size;
        private int chunkCount;

        private Builder(int verificationTag, int sourcePort, int destPort, int maxPacketSize) {
            this.verificationTag = verificationTag;
            this.sourcePort = sourcePort;
            this.destPort = destPort;
            this.maxPacketSize = SctpMath.roundDownTo4(maxPacketSize);
            this.writeChecksum = true;
            this.chunks = NO_CHUNKS;
            this.offsets = NO_OFFSETS;
            this.size = 0;
            this.chunkCount = 0;
        }

        /**
         * Enables or disables writing the checksum in {@link #build()}. It is enabled by default;
         * when disabled, the checksum field is left as four zero bytes
         * (<a href="https://datatracker.ietf.org/doc/html/rfc9653">RFC 9653</a> zero-checksum).
         *
         * @param enable whether the checksum is written
         * @return this builder
         */
        public Builder writeChecksum(boolean enable) {
            this.writeChecksum = enable;
            return this;
        }

        /**
         * Returns whether {@code chunk} can be added without the packet exceeding its maximum
         * size, that is whether its serialized size rounded up to a four-byte boundary is at most
         * {@link #bytesRemaining()}.
         *
         * @param chunk the chunk to check
         * @return true if {@link #add(Chunk)} accepts the chunk
         */
        public boolean fits(Chunk chunk) {
            return SctpMath.roundUpTo4(chunk.serializedSize()) <= bytesRemaining();
        }

        /**
         * Adds a chunk to the packet: the packet grows by the chunk's serialized size rounded up
         * to a four-byte boundary (by the common header too, on the first call), and the chunk is
         * serialized at that place by {@link #build()}.
         *
         * <p>A packet never grows past its maximum size: a chunk that does not fit is dropped
         * and the builder is left unchanged, so a caller adding a chunk whose size it does not
         * control checks {@link #fits(Chunk)} first. Dropping it, rather than failing, keeps a
         * sizing mistake from taking the association down with the thread that handles it; the
         * dropped chunk is logged at debug level.
         *
         * @param chunk the chunk to add
         * @return this builder
         */
        public Builder add(Chunk chunk) {
            if (!fits(chunk)) {
                LOGGER.log(System.Logger.Level.DEBUG, () -> "Dropping a chunk of "
                        + chunk.serializedSize() + " bytes that does not fit in the "
                        + bytesRemaining() + " bytes left in the packet");
                return this;
            }
            if (size == 0) {
                size = COMMON_HEADER_SIZE;
            }
            assert SctpMath.isDivisibleBy4(size);
            if (chunkCount == chunks.length) {
                var capacity = Math.max(4, chunkCount * 2);
                chunks = Arrays.copyOf(chunks, capacity);
                offsets = Arrays.copyOf(offsets, capacity);
            }
            chunks[chunkCount] = chunk;
            offsets[chunkCount] = size;
            chunkCount += 1;
            size = SctpMath.roundUpTo4(size + chunk.serializedSize());
            assert SctpMath.isDivisibleBy4(size);
            return this;
        }

        /**
         * Returns the number of bytes remaining before the packet reaches its maximum size.
         * Before the first chunk is added, the size of the not-yet-written common header is
         * accounted for. It is zero, never negative, when the maximum size is smaller than the
         * common header.
         *
         * @return the number of bytes remaining
         */
        public int bytesRemaining() {
            if (size == 0) {
                // The common packet header hasn't been written yet.
                return Math.max(0, maxPacketSize - COMMON_HEADER_SIZE);
            }
            return Math.max(0, maxPacketSize - size);
        }

        /**
         * Returns whether no chunk has been added since this builder was created or last built.
         *
         * @return true if the packet is empty
         */
        public boolean isEmpty() {
            return size == 0;
        }

        /**
         * Builds the packet, writing the checksum last, and resets this builder to its empty
         * state.
         *
         * <p>The CRC-32C is computed over the whole packet, whose checksum field is still zero at
         * this point, and then written byte-swapped into the big-endian field: the field stores
         * the CRC in little-endian byte order, replicating the upstream insertion quirk.
         *
         * @return the serialized packet, an array of exactly its size owned by the caller, empty
         *         if no chunk was added
         */
        public byte[] build() {
            if (size == 0) {
                return EMPTY;
            }
            var out = new byte[size];
            Wire.writeU16(out, 0, sourcePort);
            Wire.writeU16(out, 2, destPort);
            Wire.writeU32(out, 4, verificationTag);
            for (var index = 0; index < chunkCount; index++) {
                chunks[index].serializeTo(out, offsets[index]);
                chunks[index] = null;
            }
            if (writeChecksum) {
                // The checksum field is still zero at offset 8, so digesting the whole packet
                // as-is computes the CRC over the zero-checksum packet.
                var checksum = Integer.reverseBytes(crc32c(out, 0, size));
                Wire.writeU32(out, 8, checksum);
            }
            if (PacketSentEvent.enabled()) {
                var event = new PacketSentEvent();
                event.size = size;
                event.chunkCount = chunkCount;
                if (event.shouldCommit()) {
                    event.commit();
                }
            }
            size = 0;
            chunkCount = 0;
            return out;
        }
    }
}
