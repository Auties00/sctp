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

package com.github.auties00.sctp.support;

import com.github.auties00.sctp.PacketReceiver;
import com.github.auties00.sctp.PushPacketTransport;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * One end of an in-memory pipe that sends without blocking and hands each sent datagram, copied,
 * to the peer's receiver on the sending thread, as a DTLS association over an in-memory path
 * does. Sends can be dropped, as a path that lost connectivity drops them.
 */
public final class SyncPushPipe implements PushPacketTransport {
    private volatile SyncPushPipe peer;
    private volatile PacketReceiver receiver;
    private volatile boolean closed;

    /**
     * Whether this end drops what it sends instead of handing it to the peer.
     */
    public volatile boolean dropping;

    /**
     * The names of the threads that sent through this end.
     */
    public final Set<String> sendingThreads = ConcurrentHashMap.newKeySet();

    private SyncPushPipe() {
    }

    /**
     * Returns the two connected ends of a new pipe.
     *
     * @return the two ends
     */
    public static SyncPushPipe[] pair() {
        var first = new SyncPushPipe();
        var second = new SyncPushPipe();
        first.peer = second;
        second.peer = first;
        return new SyncPushPipe[]{first, second};
    }

    @Override
    public void start(PacketReceiver receiver) {
        this.receiver = receiver;
    }

    @Override
    public boolean sendsWithoutBlocking() {
        return true;
    }

    @Override
    public void send(ByteBuffer packet) throws IOException {
        if (closed) {
            throw new ClosedChannelException();
        }
        sendingThreads.add(Thread.currentThread().getName());
        var target = peer;
        var other = target.receiver;
        if (dropping || target.closed || other == null) {
            return;
        }
        var copy = new byte[packet.remaining()];
        packet.get(copy);
        other.receive(ByteBuffer.wrap(copy));
    }

    @Override
    public void close() {
        closed = true;
    }
}
