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

import com.github.auties00.sctp.exception.AssociationAbortedException;

/**
 * Takes the messages an {@link SctpSocket} receives, in place of
 * {@link SctpSocket#receive()}, once {@link SctpSocket#startDelivery(MessageHandler)} installed
 * it.
 *
 * <p><strong>Threading.</strong> The socket calls the handler on the thread that completed the
 * message: the thread its {@link PushPacketTransport} pushed the last packet of the message
 * from, or its reader thread over any other transport; the backlog of messages received before
 * delivery started is handed over on the thread that starts it. Calls never overlap: each one
 * returns before the next starts, in the order the socket made the messages ready, and the call
 * that reports the end comes last. The socket holds no lock during a call, so the handler may
 * call back into the socket, but the packets the socket receives meanwhile wait for it, so it
 * should not block.
 */
public interface MessageHandler {
    /**
     * Takes one received message, whose payload follows the contract of
     * {@link SctpSocket#receive()}.
     *
     * @param message the message
     */
    void onMessage(Message message);

    /**
     * Takes the end of the association, after its last message: the exception
     * {@link SctpSocket#receive()} would have thrown, which tells a graceful shutdown
     * ({@link AssociationAbortedException#isShutdown()}) from an abort, a failed transport or a
     * closed socket. Called once.
     *
     * @implSpec The default implementation does nothing.
     *
     * @param reason why the association ended
     */
    default void onEnd(AssociationAbortedException reason) {
    }
}
