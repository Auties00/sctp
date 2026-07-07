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

/**
 * Big-endian wire format helpers.
 *
 * <p>The helpers take an explicit {@code (byte[] buf, int offset)} pair. Unsigned 32-bit values
 * live in {@code int} as raw bits;
 * widen with {@link Integer#toUnsignedLong(int)} when a numeric value is needed.
 *
 * <p>The write methods truncate the given value to the field width.
 */
public final class Wire {
    private Wire() {
        throw new UnsupportedOperationException("Wire is a utility class");
    }

    /**
     * Reads a big-endian unsigned 16-bit integer.
     *
     * @param buf    the buffer to read from
     * @param offset the position of the first (most significant) byte
     * @return the value, in the range {@code [0, 0xFFFF]}
     */
    public static int readU16(byte[] buf, int offset) {
        return ((buf[offset] & 0xFF) << 8)
                | (buf[offset + 1] & 0xFF);
    }

    /**
     * Reads a big-endian unsigned 32-bit integer.
     *
     * @param buf    the buffer to read from
     * @param offset the position of the first (most significant) byte
     * @return the value, as raw u32 bits
     */
    public static int readU32(byte[] buf, int offset) {
        return ((buf[offset] & 0xFF) << 24)
                | ((buf[offset + 1] & 0xFF) << 16)
                | ((buf[offset + 2] & 0xFF) << 8)
                | (buf[offset + 3] & 0xFF);
    }

    /**
     * Reads a big-endian unsigned 64-bit integer.
     *
     * @param buf    the buffer to read from
     * @param offset the position of the first (most significant) byte
     * @return the value, as raw u64 bits
     */
    public static long readU64(byte[] buf, int offset) {
        return (Integer.toUnsignedLong(readU32(buf, offset)) << 32)
                | Integer.toUnsignedLong(readU32(buf, offset + 4));
    }

    /**
     * Writes a big-endian unsigned 16-bit integer. Only the low 16 bits of {@code value} are
     * written.
     *
     * @param buf    the buffer to write to
     * @param offset the position of the first (most significant) byte
     * @param value  the value to write; the low 16 bits are used
     */
    public static void writeU16(byte[] buf, int offset, int value) {
        buf[offset] = (byte) (value >>> 8);
        buf[offset + 1] = (byte) value;
    }

    /**
     * Writes a big-endian unsigned 32-bit integer.
     *
     * @param buf    the buffer to write to
     * @param offset the position of the first (most significant) byte
     * @param value  the value to write, as raw u32 bits
     */
    public static void writeU32(byte[] buf, int offset, int value) {
        buf[offset] = (byte) (value >>> 24);
        buf[offset + 1] = (byte) (value >>> 16);
        buf[offset + 2] = (byte) (value >>> 8);
        buf[offset + 3] = (byte) value;
    }

    /**
     * Writes a big-endian unsigned 64-bit integer.
     *
     * @param buf    the buffer to write to
     * @param offset the position of the first (most significant) byte
     * @param value  the value to write, as raw u64 bits
     */
    public static void writeU64(byte[] buf, int offset, long value) {
        writeU32(buf, offset, (int) (value >>> 32));
        writeU32(buf, offset + 4, (int) value);
    }
}
