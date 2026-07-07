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
 * Signals a failure to parse an SCTP packet.
 *
 * <p>The failure reason is exposed as {@link #kind()} and the exception message is the kind's
 * description. A chunk-level parse failure is carried as the exception cause, see
 * {@link #PacketParseException(ChunkParseException)}.
 */
public final class PacketParseException extends Exception {
    /**
     * The reason an SCTP packet failed to parse. The upstream {@code InvalidChunkSize} variant is
     * not ported: chunk framing failures
     * surface as {@link ChunkParseException} and are wrapped as {@link #FAILED_PARSE_CHUNK}, so it
     * is never produced upstream either.
     */
    public enum Kind {
        /**
         * Invalid packet size.
         */
        INVALID_PACKET_SIZE("Invalid packet size"),

        /**
         * Invalid packet checksum.
         */
        INVALID_CHECKSUM("Invalid packet checksum"),

        /**
         * Failed to parse chunk.
         */
        FAILED_PARSE_CHUNK("Failed to parse chunk");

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
    public PacketParseException(Kind kind) {
        super(kind.message());
        this.kind = kind;
    }

    /**
     * Creates a new exception of kind {@link Kind#FAILED_PARSE_CHUNK}, carrying the chunk parse
     * failure as the exception cause.
     *
     * @param cause the chunk parse failure
     */
    public PacketParseException(ChunkParseException cause) {
        super(Kind.FAILED_PARSE_CHUNK.message(), cause);
        this.kind = Kind.FAILED_PARSE_CHUNK;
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
