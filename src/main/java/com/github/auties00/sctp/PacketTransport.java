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

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * A connected datagram transport that hands whole packets to and from an {@link SctpSocket}
 * without copying them: the zero-copy alternative to the {@link java.nio.channels.ByteChannel}
 * accepted by {@link SctpSocket#builder(java.nio.channels.ByteChannel)}, whose reads copy every
 * datagram into the socket's buffer. A DTLS engine or an in-memory pipe that already holds each
 * received datagram in a buffer of its own implements this interface and gives that buffer away.
 *
 * <p><strong>Ownership.</strong> A buffer returned by {@link #receive()} is handed over to the
 * socket, which may keep references into it for as long as it needs the data it carries; the
 * transport must neither modify nor reuse it afterwards. A writable heap buffer whose datagram
 * starts at index zero of its backing array (array offset and position zero) is used as is,
 * whatever bytes follow its limit in the array, such as the content type and padding a DTLS 1.3
 * record keeps after its plaintext; any other buffer is copied once. A buffer passed to {@link #send(ByteBuffer)} is only valid
 * during the call: the transport writes or copies its remaining bytes before returning.
 *
 * <p><strong>Threading.</strong> The socket calls {@link #receive()} from its reader thread and
 * {@link #send(ByteBuffer)} from its writer thread (and, while closing, from the closing
 * thread), so an implementation must support one blocked {@code receive} alongside concurrent
 * sends. {@link #close()} must unblock a pending {@code receive}.
 */
public interface PacketTransport extends Closeable {
    /**
     * Blocks until the next datagram arrives and hands it over to the caller.
     *
     * @return the datagram, as the bytes between the buffer's position and limit, or
     *         {@code null} at the end of the stream (the transport was closed)
     * @throws IOException if the transport fails
     */
    ByteBuffer receive() throws IOException;

    /**
     * Sends the remaining bytes of {@code packet} as one datagram.
     *
     * @param packet the datagram, valid only during the call
     * @throws IOException if the transport is closed or fails
     */
    void send(ByteBuffer packet) throws IOException;

    /**
     * Closes the transport, unblocking a concurrently blocked {@link #receive()}.
     *
     * @throws IOException if closing fails
     */
    @Override
    void close() throws IOException;
}
