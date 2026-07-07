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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.LifecycleId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.EventSink;

import java.util.List;

/**
 * An {@link EventSink} decorator that logs every added event before forwarding it to the parent
 * sink: sent packets are dumped in {@code text2pcap} format via {@link PacketLogging}, every
 * other event as a short trace line.
 *
 * <p>The decorator is only installed when
 * {@link com.github.auties00.sctp.SctpOptions#packetLogging()} is enabled; event traces are
 * emitted through {@link System.Logger} at {@link System.Logger.Level#DEBUG} and the trace line
 * is not even built when that level is not loggable.
 */
final class LoggingEventSink implements EventSink {
    private static final System.Logger LOGGER = System.getLogger(LoggingEventSink.class.getName());

    private final EventSink parent;
    private final String name;
    private Association association;

    /**
     * Creates a logging decorator. The association whose clock timestamps the logged packets is
     * wired afterwards through {@link #association(Association)}, as the sink is created before
     * the association it decorates.
     *
     * @param parent the sink every event is forwarded to
     * @param name   the name of the socket, identifying it in the log
     */
    LoggingEventSink(EventSink parent, String name) {
        this.parent = parent;
        this.name = name;
    }

    /**
     * Wires the association whose clock timestamps the logged packets.
     *
     * @param association the association core, holding the socket's current time
     */
    void association(Association association) {
        this.association = association;
    }

    @Override
    public void add(SocketEvent event) {
        if (event instanceof SocketEvent.SendPacket(byte[] packet)) {
            PacketLogging.logPacket(name, association.now(), true, packet);
        } else if (LOGGER.isLoggable(System.Logger.Level.DEBUG)) {
            LOGGER.log(System.Logger.Level.DEBUG, describe(event));
        }
        parent.add(event);
    }

    /**
     * Renders the trace line of an event. {@link SocketEvent.SendPacket} never reaches this
     * method (it is dumped through {@link PacketLogging} in {@link #add(SocketEvent)} instead),
     * but the arm is kept so the switch stays exhaustive.
     *
     * @param event the event to render
     * @return the trace line
     */
    private static String describe(SocketEvent event) {
        return switch (event) {
            case SocketEvent.SendPacket _ -> "SendPacket";
            case SocketEvent.Connected _ -> "OnConnected";
            case SocketEvent.Error(ErrorKind kind, String message) ->
                    "OnError: " + kind + ", " + message;
            case SocketEvent.BufferedAmountLow(StreamId streamId) ->
                    "OnBufferedAmountLow: " + streamId.value();
            case SocketEvent.TotalBufferedAmountLow _ -> "OnTotalBufferedAmountLow";
            case SocketEvent.Lifecycle.FullySent(LifecycleId id) ->
                    "OnLifecycleMessageFullySent(" + id.value() + ")";
            case SocketEvent.Lifecycle.Expired(LifecycleId id) ->
                    "OnLifecycleMessageExpired(" + id.value() + ")";
            case SocketEvent.Lifecycle.MaybeExpired(LifecycleId id) ->
                    "OnLifecycleMessageMaybeExpired(" + id.value() + ")";
            case SocketEvent.Lifecycle.Delivered(LifecycleId id) ->
                    "OnLifecycleMessageDelivered(" + id.value() + ")";
            case SocketEvent.Lifecycle.End(LifecycleId id) ->
                    "OnLifecycleEnd(" + id.value() + ")";
            case SocketEvent.StreamsResetFailed(List<StreamId> streams) ->
                    "OnStreamsResetFailed(" + streams + ")";
            case SocketEvent.StreamsResetPerformed(List<StreamId> streams) ->
                    "OnStreamsResetPerformed(" + streams + ")";
            case SocketEvent.IncomingStreamsReset(List<StreamId> streams) ->
                    // Upstream names the callback OnIncomingStreamReset (singular); the log text
                    // is kept for cross-implementation log comparison.
                    "OnIncomingStreamReset(" + streams + ")";
            case SocketEvent.Closed _ -> "OnClosed()";
            case SocketEvent.Aborted(ErrorKind kind, String message) ->
                    "OnAborted(" + kind + ", " + message + ")";
            case SocketEvent.ConnectionRestarted _ -> "OnConnectionRestarted()";
        };
    }

    @Override
    public SocketEvent nextEvent() {
        return parent.nextEvent();
    }
}
