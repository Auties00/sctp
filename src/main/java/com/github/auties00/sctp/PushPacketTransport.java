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
 * A connected datagram transport that pushes each received packet into an {@link SctpSocket}
 * from a thread of its own, instead of being read by one: the counterpart of
 * {@link PacketTransport} for a transport that already runs a receiving thread, such as a DTLS
 * association whose records are opened on the thread that read them from the network. Built
 * with {@link SctpSocket#builder(PushPacketTransport)}, the socket starts no reader thread: a
 * received packet is fed to the protocol engine on the thread that hands it over, the
 * acknowledgements and data it causes are written from that thread when the transport
 * {@linkplain #sendsWithoutBlocking() sends without blocking}, and the messages it completes
 * reach the {@linkplain SctpSocket#startDelivery(MessageHandler) message handler} on that thread
 * too, so a message crosses no thread between the transport and the handler.
 *
 * <p><strong>Ownership.</strong> A buffer passed to {@link PacketReceiver#receive(ByteBuffer)}
 * is handed over to the socket under the rules of {@link PacketTransport#receive()}, and a
 * buffer passed to {@link #send(ByteBuffer)} is only valid during the call.
 *
 * <p><strong>Threading.</strong> The socket calls {@link #start(PacketReceiver)} once, before it
 * sends its first packet, and {@link #send(ByteBuffer)} from any of its threads and from the
 * threads of its callers; the transport may call the receiver from any thread, and from several
 * at once.
 */
public interface PushPacketTransport extends Closeable {
    /**
     * Starts handing every datagram received from now on to {@code receiver}, and the end of the
     * transport too. The socket calls it once, while it starts, before sending anything; a
     * datagram the transport received earlier may be handed over first or dropped, as SCTP
     * retransmits what is lost.
     *
     * @param receiver the socket's receiver of the transport's datagrams
     */
    void start(PacketReceiver receiver);

    /**
     * Sends the remaining bytes of {@code packet} as one datagram.
     *
     * @param packet the datagram, valid only during the call
     * @throws IOException if the transport is closed or fails
     */
    void send(ByteBuffer packet) throws IOException;

    /**
     * Returns whether {@link #send(ByteBuffer)} never waits for long: it hands the datagram to
     * the network, or to a bounded queue of its own that drops what does not fit, and returns.
     * A socket over such a transport writes each packet it generates from the thread that
     * generated it, the thread that pushed the packet it answers or the one that sent the
     * message it carries, rather than handing it to its writer thread; over any other transport
     * every packet is written by the writer thread, so a blocked write never stops the
     * processing of received packets.
     *
     * @implSpec The default implementation returns {@code false}.
     *
     * @return whether a send never blocks for long
     */
    default boolean sendsWithoutBlocking() {
        return false;
    }

    /**
     * Closes the transport. The transport may then tell the receiver its end, which the socket
     * ignores once it closed itself.
     *
     * @throws IOException if closing fails
     */
    @Override
    void close() throws IOException;
}
