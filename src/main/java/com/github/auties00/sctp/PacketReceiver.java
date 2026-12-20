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

import java.io.IOException;
import java.nio.ByteBuffer;

/**
 * The receiving side an {@link SctpSocket} hands to its {@link PushPacketTransport}: the
 * transport pushes every datagram it receives into it, then the transport's end. The socket's
 * receiver is safe to call from any thread, concurrently, returns once the socket handled the
 * call, and ignores a call made after the socket closed. A transport that wraps another, to
 * observe or filter what the inner one receives, implements this interface and hands its own
 * receiver to the inner transport.
 */
public interface PacketReceiver {
    /**
     * Hands one received datagram to the socket, which processes it on the calling thread: it
     * feeds it to the protocol engine, writes the packets the engine answers with when the
     * transport {@linkplain PushPacketTransport#sendsWithoutBlocking() sends without blocking},
     * hands the messages it completes to the message handler and runs the socket's handlers. A
     * datagram that arrives on a thread already inside this socket's own write, as one a
     * synchronous in-memory pipe echoes back, is processed by that thread once the write
     * returned, and one that arrives inside the socket's message handler by the socket's writer
     * thread, so the call never re-enters the socket's handlers. The messages an echo completes
     * while the socket's caller is inside a call such as a send reach the message handler from
     * the writer thread, never inside that call.
     *
     * <p>The buffer is handed over: the bytes between its position and limit are the datagram,
     * and the caller must neither modify nor reuse it afterwards. A writable heap buffer whose
     * datagram starts at index zero of its backing array is used as is; any other buffer is
     * copied once. An empty datagram is ignored.
     *
     * @param packet the datagram
     * @throws NullPointerException if {@code packet} is {@code null}
     */
    void receive(ByteBuffer packet);

    /**
     * Tells the socket the transport reached its end: the association dies, unless the socket
     * was already closed.
     */
    void end();

    /**
     * Tells the socket the transport failed: the association dies, unless the socket was already
     * closed.
     *
     * @param cause the failure
     * @throws NullPointerException if {@code cause} is {@code null}
     */
    void fail(IOException cause);
}
