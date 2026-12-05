package com.github.auties00.sctp.transmit;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.association.Socket;
import com.github.auties00.sctp.timer.SocketTime;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.time.Duration;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.exchangePackets;
import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/// A message sent without a lifetime is reliable: like dcSCTP, which gives it an infinite expiry, the association
/// retransmits it until the peer acknowledges it, however long the path is down. A path outage of a little over an
/// hour (a laptop asleep, then an ICE restart) must not turn it into an abandoned message the receiver is told to skip.
@DisplayName("Reliable message during a path outage longer than an hour")
class ReliableMessageExpiresAfterAnHourTest {
    private static final StreamId STREAM = new StreamId(1);
    private static final PayloadProtocolId PPID = new PayloadProtocolId(53);

    /// Delivers nothing from `from` while advancing both clocks to `until`, firing every timer of the sender on the way,
    /// as a path that drops every packet would.
    private static void outage(Socket from, Socket to, SocketTime until) {
        while (true) {
            while (from.pollEvent().isPresent()) {
                // every packet is lost
            }
            while (to.pollEvent().isPresent()) {
                // every packet is lost
            }
            var next = from.pollTimeout();
            if (next.compareTo(until) >= 0) {
                from.advanceTime(until);
                to.advanceTime(until);
                while (from.pollEvent().isPresent()) {
                    // lost too
                }
                return;
            }
            from.advanceTime(next);
            to.advanceTime(next);
        }
    }

    /// {@return options that never give up on the peer (as Parley configures them) and back timers off to 3 s at most}
    private static SctpOptions neverGivingUp() {
        return SctpOptions.builder()
                .rtoMin(Duration.ofMillis(100))
                .rtoInitial(Duration.ofMillis(100))
                .rtoMax(Duration.ofSeconds(3))
                .maxTimerBackoffDuration(Duration.ofSeconds(3))
                .maxRetransmissions(Integer.MAX_VALUE)
                .delayedAckMaxTimeout(Duration.ofMillis(10))
                .heartbeatInterval(Duration.ZERO)
                .build();
    }

    @Test
    @DisplayName("delivers a message sent without a lifetime once the path returns after 61 minutes")
    void deliveredAfterLongOutage() throws Exception {
        var options = neverGivingUp();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var inFlight = new byte[]{1, 2, 3};
        var queued = new byte[200_000];
        queued[0] = 7;
        socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(inFlight)), SendOptions.defaults());
        socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(queued)), SendOptions.defaults());

        outage(socketA, socketZ, new SocketTime(Duration.ofMinutes(61).toNanos()));
        assertEquals(SocketState.CONNECTED, socketA.state(), "the sender gave up on its peer");

        // The path returns: everything flows again
        exchangePackets(socketA, socketZ);

        assertEquals(2, socketZ.messagesReadyCount(), "the receiver got " + socketZ.messagesReadyCount()
                + " of the 2 reliable messages sent before the outage");
        assertArrayEquals(inFlight, toArray(socketZ.nextMessage().orElseThrow().payload()));
        assertEquals(queued.length, toArray(socketZ.nextMessage().orElseThrow().payload()).length);
    }

    @Test
    @DisplayName("delivers the reliable messages sent before a 61 minute outage, then the ones sent after it")
    void orderedStreamKeepsDelivering() throws Exception {
        var options = neverGivingUp();
        var socketA = createSocket("A", options);
        var socketZ = createSocket("Z", options);
        connectSockets(socketA, socketZ);

        var count = 0;
        for (var index = 0; index < 5; index++) {
            socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[]{(byte) index})), SendOptions.defaults());
            count++;
        }
        outage(socketA, socketZ, new SocketTime(Duration.ofMinutes(61).toNanos()));
        socketA.send(new Message(STREAM, PPID, ByteBuffer.wrap(new byte[]{(byte) 5})), SendOptions.defaults());
        count++;
        var events = exchangePackets(socketA, socketZ);

        var received = new StringBuilder();
        var ready = socketZ.messagesReadyCount();
        while (socketZ.messagesReadyCount() > 0) {
            received.append(toArray(socketZ.nextMessage().orElseThrow().payload())[0]).append(' ');
        }
        assertEquals(count, ready, "the receiver got [" + received.toString().trim() + "] of the " + count
                + " reliable messages; sender events " + events.eventsA().stream()
                .filter(event -> !(event instanceof SocketEvent.SendPacket)).toList());
    }
}
