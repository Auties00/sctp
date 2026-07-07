// Copyright 2026 The dcSCTP Authors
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

package com.github.auties00.sctp;

/**
 * The final fate of a message sent with the blocking
 * {@link SctpSocket.SendRequest#sendTracked(java.nio.ByteBuffer) sendTracked} operation, reported
 * once the socket stops tracking the message.
 */
public enum SendOutcome {
    /**
     * The peer acknowledged the whole message as delivered: its cumulative acknowledgement moved
     * beyond the message's last fragment. Note that acknowledgements carried only by gap-ack
     * blocks do not count, as the protocol allows the peer to revoke them; a message acknowledged
     * that way is reported as soon as the cumulative acknowledgement catches up.
     */
    DELIVERED,

    /**
     * The message expired before it was fully delivered: its
     * {@linkplain SctpStream.SendRequest#lifetime(java.time.Duration) lifetime} elapsed or its
     * {@linkplain SctpStream.SendRequest#maxRetransmissions(int) retransmission limit} was
     * exceeded, and the peer was told to skip it. The peer did not deliver the message.
     */
    EXPIRED,

    /**
     * The socket cannot determine whether the message was delivered or expired, for example when
     * the message expired after every fragment had already been sent and individually
     * acknowledged, but the cumulative acknowledgement never confirmed the delivery.
     */
    MAYBE_EXPIRED
}
