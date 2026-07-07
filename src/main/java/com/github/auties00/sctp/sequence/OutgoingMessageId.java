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

package com.github.auties00.sctp.sequence;

/**
 * An ID for every outgoing message, to correlate outgoing data chunks with the message it was
 * carved from. It can only be compared by equality: there is no defined ordering.
 *
 * <p>The value is an unsigned 32-bit integer stored as raw {@code int} bits; the increment wraps
 * around the u32 space.
 *
 * @param value the ID value, as raw u32 bits
 */
public record OutgoingMessageId(int value) {
    /**
     * Returns this ID advanced by {@code rhs}, wrapping around the u32 space.
     *
     * @param rhs the amount to add, as raw u32 bits
     * @return the advanced ID
     */
    public OutgoingMessageId plus(int rhs) {
        return new OutgoingMessageId(value + rhs);
    }

    /**
     * Returns the unsigned decimal representation of this ID.
     *
     * @return the unsigned decimal string
     */
    @Override
    public String toString() {
        return Integer.toUnsignedString(value);
    }
}
