package com.github.auties00.sctp.association;

import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.StreamId;
import org.junit.jupiter.api.Test;

import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Bounds what one small message costs in allocation from its send on one engine to its retrieval
 * on the other, acknowledgements included, so the short-lived objects of the send and receive
 * paths (sequence numbers, iterators, scheduler candidates, optionals, callbacks) stay few.
 */
class MessageAllocationTest {
    private static final int MESSAGE_SIZE = 1_000;

    /**
     * The most one message may allocate on both engines together: its payload is copied into a
     * fragment, a packet and a reassembled message, about three times its size, and the rest is
     * objects.
     */
    private static final long MAX_BYTES_PER_MESSAGE = 4_200;

    /**
     * Hands every packet either engine wants to send to the other, until neither has one.
     */
    private static void exchange(Socket socketA, Socket socketZ) {
        while (true) {
            var again = false;
            var eventA = socketA.pollEvent();
            if (eventA.isPresent() && eventA.get() instanceof SocketEvent.SendPacket(var packet)) {
                socketZ.handleInput(packet);
                again = true;
            }
            var eventZ = socketZ.pollEvent();
            if (eventZ.isPresent() && eventZ.get() instanceof SocketEvent.SendPacket(var packet)) {
                socketA.handleInput(packet);
                again = true;
            }
            if (!again) {
                return;
            }
        }
    }

    private static void roundTrip(Socket socketA, Socket socketZ, Message message) throws Exception {
        socketA.send(message, SendOptions.defaults());
        exchange(socketA, socketZ);
        var received = socketZ.pollMessage();
        assertEquals(MESSAGE_SIZE, received.payload().remaining());
    }

    @Test
    void aSmallMessageAllocatesLittleBeyondItsCopies() throws Exception {
        var socketA = createSocket("A");
        var socketZ = createSocket("Z");
        connectSockets(socketA, socketZ);
        var message = new Message(new StreamId(1), new PayloadProtocolId(53),
                ByteBuffer.wrap(new byte[MESSAGE_SIZE]));
        for (var i = 0; i < 30_000; i++) {
            roundTrip(socketA, socketZ, message);
        }
        var threads = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        var rounds = 5_000;
        var before = threads.getCurrentThreadAllocatedBytes();
        for (var i = 0; i < rounds; i++) {
            roundTrip(socketA, socketZ, message);
        }
        var perMessage = (threads.getCurrentThreadAllocatedBytes() - before) / rounds;
        assertTrue(perMessage <= MAX_BYTES_PER_MESSAGE,
                "a " + MESSAGE_SIZE + "-byte message allocated " + perMessage + " bytes");
    }
}
