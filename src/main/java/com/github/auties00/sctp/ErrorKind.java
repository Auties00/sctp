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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp;

/**
 * Represents the category of an error that has occurred.
 *
 * <p>This enum is used in {@link SocketEvent.Error} and {@link SocketEvent.Aborted} to provide
 * information about the nature of the error.
 */
public enum ErrorKind {
    /**
     * The operation could not be completed because of too many retransmissions or timeouts. This
     * typically indicates a loss of connectivity to the peer.
     */
    TOO_MANY_RETRIES,

    /**
     * A command was received that is only possible to execute when the socket is connected, but
     * the socket is not in a connected state.
     */
    NOT_CONNECTED,

    /**
     * Parsing of an incoming SCTP packet or its parameters failed. This can happen if the packet
     * is malformed.
     */
    PARSE_FAILED,

    /**
     * SCTP chunks were received in an unexpected sequence, which may indicate a synchronization
     * mismatch between the peers.
     */
    WRONG_SEQUENCE,

    /**
     * The peer has reported an issue by sending an {@code ERROR} or {@code ABORT} chunk. The
     * specific cause is included in the string provided with the event.
     */
    PEER_REPORTED,

    /**
     * The peer has performed a protocol violation, such as sending an invalid chunk or parameter
     * that violates the SCTP specification.
     */
    PROTOCOL_VIOLATION,

    /**
     * The socket's internal send or receive buffers have been exhausted, and no more data can be
     * queued. This can happen if data is being produced faster than it can be sent or processed.
     */
    RESOURCE_EXHAUSTION,

    /**
     * The client application has attempted to perform an invalid or unsupported operation on the
     * socket.
     */
    UNSUPPORTED_OPERATION
}
