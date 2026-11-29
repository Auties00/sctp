package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.SocketState;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.packet.chunk.ForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.IForwardTsnChunk;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.OutgoingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.ReconfigurationResponseParameter;
import com.github.auties00.sctp.receive.ReassemblyQueue;
import com.github.auties00.sctp.sequence.MessageId;
import com.github.auties00.sctp.sequence.StreamKey;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.ArrayList;
import java.util.List;

import static com.github.auties00.sctp.support.SocketTestHarness.connectSockets;
import static com.github.auties00.sctp.support.SocketTestHarness.createSocket;
import static com.github.auties00.sctp.support.SocketTestHarness.defaultOptions;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * A peer that requests an outgoing stream reset the receiver must defer, never resends the
 * request, and then floods the receiver with advancing FORWARD-TSN or I-FORWARD-TSN chunks: every
 * such chunk is deferred until the reset is performed, so the deferred work must stay within the
 * reassembly queue size, through merging or by aborting the association with Out of Resource.
 */
class DeferredResetForwardTsnTest {
    private static final int CHUNKS_PER_PACKET = 100;

    private record Peers(Socket a, Socket z, SctpOptions options, TransmissionSequenceNumber senderLast,
                         int requestSeqNbr) {
    }

    private static Peers deferReset(boolean interleaved) {
        var options = defaultOptions().toBuilder().enableMessageInterleaving(interleaved).build();
        var a = createSocket("A", options);
        var z = createSocket("Z", options);
        connectSockets(a, z);
        var senderLast = z.association().tcb().dataTracker().lastCumulativeAckedTsn().plus(1);
        var requestSeqNbr = a.association().tcb().myInitialTsn().value();
        var peers = new Peers(a, z, options, senderLast, requestSeqNbr);
        assertEquals(ReconfigurationResponseParameter.Result.IN_PROGRESS, sendResetRequest(peers));
        return peers;
    }

    private static ReconfigurationResponseParameter.Result sendResetRequest(Peers peers) {
        var request = SctpPacket.builder(peers.z().verificationTag(), peers.options().localPort(),
                        peers.options().remotePort(), peers.options().mtu())
                .add(new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        peers.requestSeqNbr(), 0, peers.senderLast(), List.of(new StreamId(1))))))
                .build();
        peers.z().handleInput(request);
        for (var event = peers.z().pollEvent(); event.isPresent(); event = peers.z().pollEvent()) {
            if (event.get() instanceof SocketEvent.SendPacket(var packet)) {
                for (var chunk : parse(peers, packet).chunks()) {
                    if (chunk instanceof ReConfigChunk(var parameters)) {
                        return assertInstanceOf(ReconfigurationResponseParameter.class, parameters.getFirst()).result();
                    }
                }
            }
        }
        return fail("no RE-CONFIG response");
    }

    private static SctpPacket parse(Peers peers, byte[] packet) {
        try {
            return SctpPacket.fromBytes(packet, peers.options());
        } catch (Exception exception) {
            throw new AssertionError(exception);
        }
    }

    /**
     * Builds a packet of advancing forward chunks, starting at {@code first}; with
     * {@code skipStream}, each chunk skips stream 2 one sequence number further than the last.
     */
    private static byte[] forwardTsnPacket(Peers peers, boolean interleaved, int first, boolean skipStream) {
        var builder = SctpPacket.builder(peers.z().verificationTag(), peers.options().localPort(),
                peers.options().remotePort(), 64 * 1024);
        for (var i = 0; i < CHUNKS_PER_PACKET; i++) {
            var index = first + i;
            var tsn = peers.senderLast().plus(1 + index);
            if (interleaved) {
                var skipped = skipStream
                        ? List.of(new SkippedStream.IForwardTsn(StreamKey.ordered(new StreamId(2)), new MessageId(index)))
                        : List.<SkippedStream.IForwardTsn>of();
                builder.add(new IForwardTsnChunk(tsn, skipped));
            } else {
                var skipped = skipStream
                        ? List.of(new SkippedStream.ForwardTsn(new StreamId(2), new StreamSequenceNumber(index)))
                        : List.<SkippedStream.ForwardTsn>of();
                builder.add(new ForwardTsnChunk(tsn, skipped));
            }
        }
        return builder.build();
    }

    private static List<SocketEvent> drain(Socket socket) {
        var events = new ArrayList<SocketEvent>();
        for (var event = socket.pollEvent(); event.isPresent(); event = socket.pollEvent()) {
            events.add(event.get());
        }
        return events;
    }

    @ParameterizedTest(name = "interleaved={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("merges a flood of advancing forward chunks without skipped streams into one deferred entry")
    void mergeableFloodStaysBounded(boolean interleaved) {
        var peers = deferReset(interleaved);
        var queue = peers.z().association().tcb().reassemblyQueue();
        var max = peers.options().maxReceiverWindowBufferSize();
        for (var packet = 0; packet < 20_000; packet++) {
            peers.z().handleInput(forwardTsnPacket(peers, interleaved, packet * CHUNKS_PER_PACKET, false));
            drain(peers.z());
            assertTrue(queue.queuedBytes() <= max,
                    "after " + (packet + 1) * CHUNKS_PER_PACKET + " chunks the queue holds " + queue.queuedBytes() + " bytes");
        }
        assertEquals(ReassemblyQueue.MIN_ENTRY_CHARGE_BYTES, queue.queuedBytes());
        assertEquals(SocketState.CONNECTED, peers.z().state());

        // The peer finally resends its request: the reset is performed and the deferred work released.
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, sendResetRequest(peers));
        assertEquals(0, queue.queuedBytes());
    }

    @ParameterizedTest(name = "interleaved={0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("aborts with Out of Resource when unmergeable deferred forward chunks would overflow the queue")
    void unmergeableFloodAborts(boolean interleaved) {
        var peers = deferReset(interleaved);
        var queue = peers.z().association().tcb().reassemblyQueue();
        var max = peers.options().maxReceiverWindowBufferSize();
        var perChunk = ReassemblyQueue.MIN_ENTRY_CHARGE_BYTES + ReassemblyQueue.SKIPPED_STREAM_CHARGE_BYTES;
        var limit = max / perChunk / CHUNKS_PER_PACKET + 2;
        for (var packet = 0; packet < 10 * limit; packet++) {
            peers.z().handleInput(forwardTsnPacket(peers, interleaved, packet * CHUNKS_PER_PACKET, true));
            var events = drain(peers.z());
            if (events.stream().anyMatch(event ->
                    event instanceof SocketEvent.Aborted(var kind, var _) && kind == ErrorKind.RESOURCE_EXHAUSTION)) {
                assertTrue(packet >= limit - 3 && packet <= limit, "aborted after " + packet + " packets, expected about " + limit);
                assertEquals(SocketState.CLOSED, peers.z().state());
                return;
            }
            assertTrue(queue.queuedBytes() <= max,
                    "after " + (packet + 1) * CHUNKS_PER_PACKET + " chunks the queue holds " + queue.queuedBytes() + " bytes");
        }
        fail("the receiver took " + 10 * limit * CHUNKS_PER_PACKET + " deferred forward chunks, "
                + queue.queuedBytes() + " bytes, without aborting");
    }
}
