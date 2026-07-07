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
 * Signals a failure to parse a TLV data type (chunk, parameter or error cause).
 *
 * <p>The failure reason is exposed as {@link #kind()} and the exception message is the kind's
 * description.
 */
public final class ChunkParseException extends Exception {
    /**
     * The reason a TLV data type failed to parse. The upstream {@code InvalidPadding} variant is
     * not ported: padding is tolerated on read, never validated, so it is never produced upstream
     * either.
     */
    public enum Kind {
        /**
         * The TLV data has an invalid length field, or payload size.
         */
        INVALID_LENGTH("The TLV data has an invalid length field, or payload size"),

        /**
         * Unexpected TLV type.
         */
        INVALID_TYPE("Unexpected TLV type"),

        /**
         * Invalid value.
         */
        INVALID_VALUE("Invalid value");

        private final String message;

        Kind(String message) {
            this.message = message;
        }

        /**
         * Returns the human-readable description of this kind, identical to the upstream error
         * message.
         *
         * @return the description
         */
        public String message() {
            return message;
        }
    }

    private final Kind kind;

    /**
     * Creates a new exception of the given kind. The exception message is the kind's
     * {@link Kind#message()}.
     *
     * @param kind the reason parsing failed
     */
    public ChunkParseException(Kind kind) {
        super(kind.message());
        this.kind = kind;
    }

    /**
     * Returns the reason parsing failed.
     *
     * @return the kind of this exception
     */
    public Kind kind() {
        return kind;
    }
}
