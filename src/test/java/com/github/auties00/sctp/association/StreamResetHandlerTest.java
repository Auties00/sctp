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
// Ported to Java from dcsctp (https://github.com/webrtc/dcsctp)

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.Message;
import com.github.auties00.sctp.PayloadProtocolId;
import com.github.auties00.sctp.association.SctpOptions;
import com.github.auties00.sctp.association.SendOptions;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.sequence.StreamSequenceNumber;
import com.github.auties00.sctp.sequence.TransmissionSequenceNumber;
import com.github.auties00.sctp.packet.parameter.AddIncomingStreamsRequestParameter;
import com.github.auties00.sctp.packet.parameter.AddOutgoingStreamsRequestParameter;
import com.github.auties00.sctp.packet.parameter.IncomingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.parameter.SsnTsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.OutgoingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.ReconfigurationResponseParameter;
import com.github.auties00.sctp.packet.SctpPacket;
import com.github.auties00.sctp.packet.SkippedStream;
import com.github.auties00.sctp.support.DataSequencer;
import org.junit.jupiter.api.Test;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.Random;

import static com.github.auties00.sctp.support.SocketTestHarness.toArray;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class StreamResetHandlerTest {
    private record TestObjects(Association association, StreamResetHandler handler, Events events) {
    }

    private static byte[] bytes(String payload) {
        return payload.getBytes(StandardCharsets.US_ASCII);
    }

    // Port of the Rust create_test_objects fixture. The Rust test constructs the Context struct
    // literally with the same fields that Context::new (the Java Association constructor) fills
    // in; the constructor is used here as the fields are final. The only field difference is that the
    // Rust test creates the heartbeat timeout timer with a 1s duration whereas the constructor
    // uses options.rtoInitial() (500ms). This is unobservable, as these tests never start heartbeat
    // timers.
    private static TestObjects createTestObjects(TransmissionSequenceNumber myInitialTsn, TransmissionSequenceNumber peerInitialTsn) {
        var options = SctpOptions.defaults();
        var capabilities = new Capabilities(
                false, false, true, false, 0, 0); // reconfig: true, ..Default::default()

        var events = new Events();

        var tcb = new TransmissionControlBlock(
                options,
                0, // my_verification_tag
                myInitialTsn,
                0, // peer_verification_tag
                peerInitialTsn,
                0, // tie_tag
                131072, // a_rwnd
                capabilities,
                events);

        var association = new Association("", options, events, new Random(0));
        association.state(new State.Established(tcb));

        return new TestObjects(association, association.streamResetHandler, events);
    }

    private static SctpPacket expectSentPacket(Events events, SctpOptions options) {
        while (true) {
            var event = events.nextEvent();
            assertNotNull(event, "expected event");
            switch (event) {
                case SocketEvent.SendPacket(var packet) -> {
                    return assertDoesNotThrow(
                            () -> SctpPacket.fromBytes(packet, options), "valid packet");
                }
                case SocketEvent.BufferedAmountLow _ -> {
                    // Ignore these: handling them explicitly in the tests just create noise.
                }
                default -> fail("Expected SendPacket, got " + event);
            }
        }
    }

    private static ReConfigChunk expectSentReconfigChunk(Events events, SctpOptions options) {
        var packet = expectSentPacket(events, options);
        for (var chunk : packet.chunks()) {
            if (chunk instanceof ReConfigChunk r) {
                return r;
            }
        }
        return fail("Expected ReConfig chunk");
    }

    private static ReconfigurationResponseParameter expectSentReconfigResponse(
            Events events, SctpOptions options) {
        var chunk = expectSentReconfigChunk(events, options);
        for (var parameter : chunk.parameters()) {
            if (parameter instanceof ReconfigurationResponseParameter r) {
                return r;
            }
        }
        return fail("Expected ReconfigurationResponse");
    }

    private static OutgoingSsnResetRequestParameter expectSentResetRequest(
            Events events, SctpOptions options) {
        var chunk = expectSentReconfigChunk(events, options);
        for (var parameter : chunk.parameters()) {
            if (parameter instanceof OutgoingSsnResetRequestParameter r) {
                return r;
            }
        }
        return fail("Expected OutgoingSsnResetRequest");
    }

    private static void expectIncomingStreamResetEvent(Events events,
                                                       List<StreamId> expectedStreams) {
        var event = events.nextEvent();
        assertNotNull(event, "expected event");
        switch (event) {
            case SocketEvent.IncomingStreamsReset(var streams) ->
                    assertEquals(expectedStreams, streams);
            default -> fail("Expected IncomingStreamsReset, got " + event);
        }
    }

    @Test
    void chunkWithNoParametersReturnsError() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of()));

        var event = t.events().nextEvent();
        assertNotNull(event, "expected event");
        switch (event) {
            case SocketEvent.Error(var kind, var msg) -> {
                assertEquals(ErrorKind.PROTOCOL_VIOLATION, kind);
                assertEquals("RE-CONFIG chunk must have at least one parameter", msg);
            }
            default -> fail("Expected Error, got " + event);
        }
    }

    @Test
    void chunkWithInvalidParametersReturnsError() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        // Two OutgoingSSNResetRequestParameter in a RE-CONFIG is not valid.
        var param1 = new OutgoingSsnResetRequestParameter(
                1, 10, new TransmissionSequenceNumber(10), List.of(new StreamId(1)));
        var param2 = new OutgoingSsnResetRequestParameter(
                2, 10, new TransmissionSequenceNumber(10), List.of(new StreamId(2)));

        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(param1, param2)));

        var event = t.events().nextEvent();
        assertNotNull(event, "expected event");
        switch (event) {
            case SocketEvent.Error(var kind, var msg) -> {
                assertEquals(ErrorKind.PROTOCOL_VIOLATION, kind);
                assertEquals(
                        "RE-CONFIG chunk must not have multiple Outgoing SSN Reset Request parameters",
                        msg);
            }
            default -> fail("Expected Error, got " + event);
        }
    }

    @Test
    void failToDeliverWithoutResettingStream() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq = new DataSequencer(new StreamId(1));

        // Receive two messages (moves next expected SSN from 0 to 2).
        var tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq.ordered(bytes("1234"), "BE"));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), seq.ordered(bytes("2345"), "BE"));

        assertArrayEquals(bytes("1234"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertArrayEquals(bytes("2345"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertNull(tcb.reassemblyQueue().nextMessage());

        // Simulate sender resetting the stream (SSN reset to 0) but receiver NOT processing it.
        // DataSequencer::new WILL reset SSN to 0.
        seq = new DataSequencer(new StreamId(1));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(12), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(12), seq.ordered(bytes("3456"), "BE"));

        // Should NOT be delivered because ReassemblyQueue expects SSN=2, but got SSN=0.
        assertNull(tcb.reassemblyQueue().nextMessage());
    }

    @Test
    void resetStreamsNotDeferred() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq = new DataSequencer(new StreamId(1));

        // Receive two messages (moves next expected SSN from 0 to 2).
        var tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq.ordered(bytes("1234"), "BE"));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), seq.ordered(bytes("2345"), "BE"));

        assertArrayEquals(bytes("1234"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertArrayEquals(bytes("2345"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertNull(tcb.reassemblyQueue().nextMessage());

        // Reset, SID=1, TSN=11 (fulfilled).
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(1)));

        var response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, response.result());

        // Reset data sequencer for Stream 1 (simulating sender reset)
        seq = new DataSequencer(new StreamId(1));

        tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(12), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(12), seq.ordered(bytes("3456"), "BE"));

        assertArrayEquals(bytes("3456"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
    }

    @Test
    void resetStreamsDeferred() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq = new DataSequencer(new StreamId(1));

        // TSN 10 is received and acked.
        var tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq.ordered(bytes("1234"), "BE"));

        // Send reset request saying last assigned TSN is 11 (which is missing).
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        // Expect InProgress response (and no IncomingStreamsReset yet)
        var response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.IN_PROGRESS, response.result());

        SocketEvent event;
        while ((event = t.events().nextEvent()) != null) {
            if (event instanceof SocketEvent.IncomingStreamsReset) {
                fail("Unexpected IncomingStreamsReset event: " + event);
            }
        }

        // Receive the missing TSN 11.
        tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), seq.ordered(bytes("2345"), "BE"));

        // Process the same request again.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        // Expect IncomingStreamsReset first
        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(1)));

        // Expect SuccessPerformed response
        response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, response.result());

        // Verify that stream was reset by resetting the sender and expect the message (SSN=0) to be
        // delivered.
        seq = new DataSequencer(new StreamId(1));

        tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(12), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(12), seq.ordered(bytes("3456"), "BE"));

        assertArrayEquals(bytes("1234"), toArray(tcb.reassemblyQueue().nextMessage().payload())); // TSN=10
        assertArrayEquals(bytes("2345"), toArray(tcb.reassemblyQueue().nextMessage().payload())); // TSN=11
        assertArrayEquals(bytes("3456"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
    }

    @Test
    void resetStreamsDeferredOnlySelectedStreams() {
        // This test verifies the receiving behavior of receiving messages on
        // streams 1, 2 and 3, and receiving a reset request on stream 1, 2, causing
        // deferred reset processing.

        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq1 = new DataSequencer(new StreamId(1));
        var seq2 = new DataSequencer(new StreamId(2));
        var seq3 = new DataSequencer(new StreamId(3));

        // Reset stream 1,2 with "last assigned TSN=12" (current TSN=10).
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(12), List.of(new StreamId(1), new StreamId(2))))));
        // Expect InProgress
        var response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.IN_PROGRESS, response.result());

        var tcb = t.association().tcb();
        // TSN 10, SID 1: before TSN 12 -> deliver
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq1.ordered(bytes("1111"), "BE"));
        assertArrayEquals(bytes("1111"), toArray(tcb.reassemblyQueue().nextMessage().payload()));

        // TSN 11, SID 2: before TSN 12 -> deliver
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), seq2.ordered(bytes("2222"), "BE"));
        assertArrayEquals(bytes("2222"), toArray(tcb.reassemblyQueue().nextMessage().payload()));

        // TSN 12, SID 3: at TSN 12 -> deliver
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(12), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(12), seq3.ordered(bytes("3333"), "BE"));
        assertArrayEquals(bytes("3333"), toArray(tcb.reassemblyQueue().nextMessage().payload()));

        // TSN 13, SID 1: after TSN 12 and SID=1 -> defer
        seq1 = new DataSequencer(new StreamId(1));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(13), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(13), seq1.ordered(bytes("1-new"), "BE"));
        assertNull(tcb.reassemblyQueue().nextMessage());

        // TSN 14, SID 2: after TSN 12 and SID=2 -> defer
        seq2 = new DataSequencer(new StreamId(2));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(14), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(14), seq2.ordered(bytes("2-new"), "BE"));
        assertNull(tcb.reassemblyQueue().nextMessage());

        // TSN 15, SID 3: after TSN 12, but SID 3 is not reset -> deliver
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(15), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(15), seq3.ordered(bytes("4444"), "BE"));
        assertArrayEquals(bytes("4444"), toArray(tcb.reassemblyQueue().nextMessage().payload()));

        // Process request again (TSN=12 is received, this can be performed.)
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        11, 3, new TransmissionSequenceNumber(12), List.of(new StreamId(1), new StreamId(2))))));

        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(1), new StreamId(2)));

        response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, response.result());

        // The deferred messages from SID=1 and SID=2 can now be delivered.
        tcb = t.association().tcb();
        assertArrayEquals(bytes("1-new"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertArrayEquals(bytes("2-new"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertNull(tcb.reassemblyQueue().nextMessage());
    }

    @Test
    void resetAllStreamsDeferred() {
        // Per RFC 6525 Section 4.1 / 5.2.2 (E3), an empty list of stream numbers in an Outgoing
        // SSN Reset Request parameter indicates that all streams shall be reset.
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq1 = new DataSequencer(new StreamId(1));

        // TSN 10 (SSN 0) is received and delivered, advancing stream 1's expected SSN to 1.
        var tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq1.ordered(bytes("1111"), "BE"));
        assertArrayEquals(bytes("1111"), toArray(tcb.reassemblyQueue().nextMessage().payload()));

        // TSN 11 (SSN 1) is sent before the reset, but delayed in the network.
        var delayedTsn11 = seq1.ordered(bytes("2222"), "BE");

        // A reset request for all streams with "last assigned TSN=11": as TSN 11 has not arrived
        // yet, this enters deferred reset processing.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of()))));
        var response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.IN_PROGRESS, response.result());

        // The post-reset message TSN 12 (SSN 0) arrives before TSN 11; as its TSN is beyond 11,
        // it is deferred until the stream reset is performed.
        var seq1PostReset = new DataSequencer(new StreamId(1));
        tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(12), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(12), seq1PostReset.ordered(bytes("1-new"), "BE"));
        assertNull(tcb.reassemblyQueue().nextMessage());

        // The delayed pre-reset TSN 11 (SSN 1) arrives and is delivered.
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), delayedTsn11);
        assertArrayEquals(bytes("2222"), toArray(tcb.reassemblyQueue().nextMessage().payload()));

        // Drains any SACK events emitted earlier.
        while (t.events().nextEvent() != null) {
            // Nothing to check.
        }

        // The peer retransmits the reset request now that TSN 11 has been received.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of()))));

        expectIncomingStreamResetEvent(t.events(), List.of());
        response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, response.result());

        // The deferred post-reset message (TSN 12, SSN 0) is now reassembled and delivered.
        tcb = t.association().tcb();
        assertArrayEquals(bytes("1-new"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertNull(tcb.reassemblyQueue().nextMessage());
    }

    @Test
    void resetStreamsDefersForwardTsn() {
        // This test verifies that FORWARD-TSNs are deferred if they want to move
        // the cumulative ack TSN point past sender's last assigned TSN.
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq = new DataSequencer(new StreamId(42));

        // Simulate sender sends:
        // * TSN 10 (SSN=0, BE, lost),
        // * TSN 11 (SSN=1, BE, lost),
        // * TSN 12 (SSN=2, BE, lost)
        // * RESET THE STREAM
        // * TSN 13 (SSN=0, B, received)
        // * TSN 14 (SSN=0, E, lost),
        // * TSN 15 (SSN=1, BE, received)

        seq.ordered(bytes("1234"), "BE"); // _tsn10
        seq.ordered(bytes("2345"), "BE"); // _tsn11
        seq.ordered(bytes("3456"), "BE"); // _tsn12

        // Request reset. Sender's last assigned TSN is 12, which is not seen -> defer.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(12), List.of(new StreamId(42))))));
        assertEquals(
                ReconfigurationResponseParameter.Result.IN_PROGRESS,
                expectSentReconfigResponse(t.events(), t.association().options).result());

        // Reset data sequencer, making it set SSN=0.
        seq = new DataSequencer(new StreamId(42));

        var tcb = t.association().tcb();
        // TSN 13, B, after TSN=12 -> defer
        var tsn13 = seq.ordered(bytes("part1"), "B");
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(13), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(13), tsn13);
        assertNull(tcb.reassemblyQueue().nextMessage());

        // TSN 14 (lost), TSN 15, BE, after TSN=12 -> defer
        seq.ordered(bytes("part2"), "E"); // _tsn14

        var tsn15 = seq.ordered(bytes("next"), "BE");
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(15), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(15), tsn15);
        assertNull(tcb.reassemblyQueue().nextMessage());

        // Time passes, sender decides to send FORWARD-TSN up to the RESET.
        // Forward TSN 12.
        tcb.dataTracker().handleForwardTsn(SocketTime.zero(), new TransmissionSequenceNumber(12));
        tcb.reassemblyQueue().handleForwardTsn(
                new TransmissionSequenceNumber(12),
                List.of(new SkippedStream.ForwardTsn(new StreamId(42), new StreamSequenceNumber(2))));

        // The receiver sends a SACK in response to that.
        // The stream hasn't been reset yet, but the sender now decides that TSN=13-14 is to be
        // skipped. As this has a TSN 14, after TSN=12 -> defer it.
        tcb.dataTracker().handleForwardTsn(SocketTime.zero(), new TransmissionSequenceNumber(14));
        tcb.reassemblyQueue().handleForwardTsn(
                new TransmissionSequenceNumber(14),
                List.of(new SkippedStream.ForwardTsn(new StreamId(42), new StreamSequenceNumber(0))));

        // Reset the stream -> deferred TSNs should be delivered.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        11, 3, new TransmissionSequenceNumber(12), List.of(new StreamId(42))))));

        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(42)));

        assertEquals(
                ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                expectSentReconfigResponse(t.events(), t.association().options).result());

        tcb = t.association().tcb();
        // Expect TSN 15 (SSN 1) to be delivered.
        // TSN 13+14 (SSN 0) was skipped via ForwardTSN.
        assertArrayEquals(bytes("next"), toArray(tcb.reassemblyQueue().nextMessage().payload()));
        assertNull(tcb.reassemblyQueue().nextMessage());
    }

    @Test
    void sendOutgoingRequestDirectly() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(1)));

        var req = expectSentResetRequest(t.events(), t.association().options);
        assertEquals(List.of(new StreamId(1)), req.streams());
        assertEquals(0, req.requestSeqNbr()); // Initial req seq nbr starts at 0 (my_initial_tsn)
    }

    @Test
    void resetMultipleStreamsInOneRequest() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(1), new StreamId(3)));

        var req = expectSentResetRequest(t.events(), t.association().options);
        var streams = new ArrayList<>(req.streams());
        streams.sort(Comparator.comparingInt(StreamId::value));
        assertEquals(List.of(new StreamId(1), new StreamId(3)), streams);
    }

    @Test
    void sendOutgoingRequestDeferred() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        // Add a message large enough to be fragmented and produce some of it to make it "partially
        // sent".
        var largePayload = new byte[2000];
        t.association().sendQueue.add(
                SocketTime.zero(),
                new Message(new StreamId(42), new PayloadProtocolId(53), ByteBuffer.wrap(largePayload)),
                SendOptions.defaults());

        // Produce a chunk (partial send).
        // Produce 1000 bytes.
        var chunk = t.association().sendQueue.produce(SocketTime.zero(), 1000);
        assertNotNull(chunk); // chunk.is_some()

        // Request reset.
        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(42)));

        // Should NOT send a request yet because stream is pending (has partially sent data).
        SocketEvent event;
        while ((event = t.events().nextEvent()) != null) {
            if (event instanceof SocketEvent.SendPacket(var packetBytes)) {
                var packet = SctpPacket.fromBytes(packetBytes, t.association().options);
                if (packet.chunks().stream().anyMatch(c -> c instanceof ReConfigChunk)) {
                    fail("Unexpected ReConfig chunk - should be deferred");
                }
            }
        }

        // Now drain the send queue (simulating sending the pending data).
        while (t.association().sendQueue.produce(SocketTime.zero(), 1000) != null) {
            // is_some()
        }

        // Trigger check again.
        t.association().sendBufferedPackets(SocketTime.zero());

        // NOW it should send the request.
        var req = expectSentResetRequest(t.events(), t.association().options);
        assertEquals(List.of(new StreamId(42)), req.streams());
    }

    @Test
    void sendOutgoingResettingOnPositiveResponse() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(1)));

        var req = expectSentResetRequest(t.events(), t.association().options);
        var reqSeqNbr = req.requestSeqNbr();

        // Receive Success response
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                        reqSeqNbr,
                        ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                        Optional.empty()))));

        // Should NOT trigger any new packet (no response to a response)
        // But SHOULD trigger StreamsResetPerformed
        var event = t.events().nextEvent();
        assertNotNull(event, "expected event");
        switch (event) {
            case SocketEvent.StreamsResetPerformed(var streams) ->
                    assertEquals(List.of(new StreamId(1)), streams);
            default -> fail("Unexpected event: " + event);
        }
    }

    @Test
    void sendOutgoingResetRollbackOnError() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(1)));

        var req = expectSentResetRequest(t.events(), t.association().options);
        var reqSeqNbr = req.requestSeqNbr();

        // Receive Error response
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                        reqSeqNbr,
                        ReconfigurationResponseParameter.Result.ERROR_BAD_SEQUENCE_NUMBER,
                        Optional.empty()))));

        var event = t.events().nextEvent();
        assertNotNull(event, "expected event");
        switch (event) {
            case SocketEvent.StreamsResetFailed(var streams) ->
                    assertEquals(List.of(new StreamId(1)), streams);
            default -> fail("Unexpected event: " + event);
        }
    }

    @Test
    void sendOutgoingResetRetransmitOnInProgress() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(1)));

        var req = expectSentResetRequest(t.events(), t.association().options);
        var reqSeqNbr = req.requestSeqNbr();

        // Receive InProgress response
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                        reqSeqNbr,
                        ReconfigurationResponseParameter.Result.IN_PROGRESS,
                        Optional.empty()))));

        // Should NOT trigger any new reconfig packet immediately. Drain events to be sure.
        SocketEvent event;
        while ((event = t.events().nextEvent()) != null) {
            if (event instanceof SocketEvent.SendPacket(var packetBytes)) {
                var packet = SctpPacket.fromBytes(packetBytes, t.association().options);
                if (packet.chunks().stream().anyMatch(c -> c instanceof ReConfigChunk)) {
                    fail("Unexpected ReConfig chunk");
                }
            }
        }

        // Advance time by RTO to trigger timeout
        var rto = t.association().tcb().rto().rto();
        var now = SocketTime.zero().plus(rto);

        t.handler().handleReconfigTimeout(now);

        // Should trigger retransmission
        req = expectSentResetRequest(t.events(), t.association().options);
        assertEquals(List.of(new StreamId(1)), req.streams());
        assertEquals(reqSeqNbr, req.requestSeqNbr());
    }

    @Test
    void resetWhileRequestIsSentWillQueue() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        // Reset stream 1.
        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(1)));

        // Expect packet (reset request).
        var req = expectSentResetRequest(t.events(), t.association().options);
        assertEquals(List.of(new StreamId(1)), req.streams());
        var reqSeqNbr = req.requestSeqNbr();

        // Reset streams 2 and 3 while request is in-flight.
        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(2), new StreamId(3)));

        // Try to send packets. Should NOT produce new ReConfig (because one is in flight).
        t.association().sendBufferedPackets(SocketTime.zero());
        SocketEvent event;
        while ((event = t.events().nextEvent()) != null) {
            if (event instanceof SocketEvent.SendPacket(var packetBytes)) {
                var packet = SctpPacket.fromBytes(packetBytes, t.association().options);
                if (packet.chunks().stream().anyMatch(c -> c instanceof ReConfigChunk)) {
                    fail("Unexpected ReConfig chunk");
                }
            }
        }

        // Receive response for first request.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                        reqSeqNbr,
                        ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                        Optional.empty()))));

        // Expect StreamsResetPerformed for the first request
        var performedEvent = t.events().nextEvent();
        assertNotNull(performedEvent, "expected event");
        switch (performedEvent) {
            case SocketEvent.StreamsResetPerformed(var streams) ->
                    assertEquals(List.of(new StreamId(1)), streams);
            default -> fail("Unexpected event: " + performedEvent);
        }

        // NOW the second request should be sent.
        req = expectSentResetRequest(t.events(), t.association().options);
        var streams = new ArrayList<>(req.streams());
        streams.sort(Comparator.comparingInt(StreamId::value));
        assertEquals(List.of(new StreamId(2), new StreamId(3)), streams);
        assertEquals(reqSeqNbr + 1, req.requestSeqNbr()); // wrapping_add(1)
    }

    @Test
    void sendIncomingResetJustReturnsNothingPerformed() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new IncomingSsnResetRequestParameter(
                        10, List.of(new StreamId(1))))));

        var resp = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(10, resp.responseSeqNbr());
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_NOTHING_TO_DO, resp.result());
    }

    @Test
    void sendOutgoingResetRetransmitOnInProgressDoesNotIncrementErrorCounter() throws Exception {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        t.handler().resetStreams(
                SocketTime.zero(), List.of(new StreamId(42)));

        var req = expectSentResetRequest(t.events(), t.association().options);
        var reqSeqNbr = req.requestSeqNbr();

        // Simulate that the peer responded "In Progress".
        // Processing "In Progress" should NOT increment error counter.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                        reqSeqNbr,
                        ReconfigurationResponseParameter.Result.IN_PROGRESS,
                        Optional.empty()))));

        assertEquals(0, t.association().transmissionErrorCounter.value());

        // Timer expires. Should re-send, but NOT increment error counter.
        var rto = t.association().tcb().rto().rto();
        var now = SocketTime.zero().plus(rto);
        t.handler().handleReconfigTimeout(now);

        assertEquals(0, t.association().transmissionErrorCounter.value());
        req = expectSentResetRequest(t.events(), t.association().options);
        assertEquals(reqSeqNbr, req.requestSeqNbr());

        // Timer expires AGAIN. Now it SHOULD increment error counter.
        now = now.plus(rto);
        t.handler().handleReconfigTimeout(now);
        assertEquals(1, t.association().transmissionErrorCounter.value());
    }

    @Test
    void sendSameRequestTwiceIsIdempotent() {
        // Simulate that receiving the same chunk twice (due to network issues,
        // or retransmissions, causing a RECONFIG to be re-received) is idempotent.
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        for (var i = 0; i < 2; i++) {
            t.handler().handleReconfig(
                    SocketTime.zero(),
                    new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                            10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

            assertEquals(
                    ReconfigurationResponseParameter.Result.IN_PROGRESS,
                    expectSentReconfigResponse(t.events(), t.association().options).result());
        }
    }

    @Test
    void performCloseAfterOneFirstFailing() {
        // Inject a stream reset on the first expected TSN (which hasn't been seen).
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        // Peer Initial TSN is 10.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10,
                        3,
                        new TransmissionSequenceNumber(10), // Missing (current is before 10)
                        List.of(new StreamId(1))))));

        // The socket is expected to say "in progress" as that TSN hasn't been seen.
        var response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.IN_PROGRESS, response.result());

        var seq = new DataSequencer(new StreamId(1));

        // Let the socket receive the TSN.
        var tcb = t.association().tcb();
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq.ordered(bytes("1234"), "BE"));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);

        // And emulate that time has passed, and the peer retries the stream reset,
        // but now with an incremented request sequence number.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        11, 3, new TransmissionSequenceNumber(10), List.of(new StreamId(1))))));

        // This is supposed to be handled well.
        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(1)));
        assertEquals(
                ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                expectSentReconfigResponse(t.events(), t.association().options).result());
    }

    @Test
    void resetStreamsDeferredRetransmissionWithSameSeqNumSuccess() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq = new DataSequencer(new StreamId(1));

        // 1. Receive request N -> conditions not met -> respond "In Progress"
        // 2. Conditions met (TSN received)
        // 3. Receive request N (retransmission) -> re-evaluate -> respond "Success"

        var tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq.ordered(bytes("10"), "BE"));

        // Request reset 10, waiting for 12.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(12), List.of(new StreamId(1))))));

        var response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.IN_PROGRESS, response.result());

        // Receive 11, 12.
        tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), seq.ordered(bytes("11"), "BE"));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(12), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(12), seq.ordered(bytes("12"), "BE"));

        // Drain SACKs
        while (t.events().nextEvent() != null) {
            // is_some()
        }

        // Retransmit SAME request (10).
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(12), List.of(new StreamId(1))))));

        // Expect reset performed event first
        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(1)));

        response = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, response.result());
    }

    @Test
    void resetStreamsDeferredWithNewSeqNumSuccess() {
        // Backward compatibility (old behavior):
        // 1. Receive request N -> conditions not met -> respond "In Progress"
        // 2. Conditions met
        // 3. Receive request N+1 -> rreat as new -> respond "Success"

        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq = new DataSequencer(new StreamId(1));

        // Request reset 10, waiting for 11.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        assertEquals(
                ReconfigurationResponseParameter.Result.IN_PROGRESS,
                expectSentReconfigResponse(t.events(), t.association().options).result());

        // Receive 10, 11
        var tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq.ordered(bytes("10"), "BE"));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), seq.ordered(bytes("11"), "BE"));

        // Drain SACKs
        while (t.events().nextEvent() != null) {
            // is_some()
        }

        // New request 11.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        11, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        // Expect reset performed event first
        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(1)));

        assertEquals(
                ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                expectSentReconfigResponse(t.events(), t.association().options).result());
    }

    @Test
    void resetStreamsDeferredRetransmissionStillInProgress() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);

        // Request reset 10, waiting for 11.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        assertEquals(
                ReconfigurationResponseParameter.Result.IN_PROGRESS,
                expectSentReconfigResponse(t.events(), t.association().options).result());

        // Retransmit same request 10. Condition still not met.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        assertEquals(
                ReconfigurationResponseParameter.Result.IN_PROGRESS,
                expectSentReconfigResponse(t.events(), t.association().options).result());
    }

    @Test
    void resetStreamsSuccessIdempotency() {
        var myInitialTsn = new TransmissionSequenceNumber(0);
        var peerInitialTsn = new TransmissionSequenceNumber(10);
        var t = createTestObjects(myInitialTsn, peerInitialTsn);
        var seq = new DataSequencer(new StreamId(1));

        var tcb = t.association().tcb();
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(10), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(10), seq.ordered(bytes("10"), "BE"));
        tcb.dataTracker().observe(SocketTime.zero(), new TransmissionSequenceNumber(11), false);
        tcb.reassemblyQueue().add(new TransmissionSequenceNumber(11), seq.ordered(bytes("11"), "BE"));

        // Request reset 10, waiting for 11. Conditions met.
        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        // Expect reset performed event first
        expectIncomingStreamResetEvent(t.events(), List.of(new StreamId(1)));

        assertEquals(
                ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                expectSentReconfigResponse(t.events(), t.association().options).result());

        // Retransmit same request 10.
        // Drain any pending events (SACKs)
        while (t.events().nextEvent() != null) {
            // is_some()
        }

        t.handler().handleReconfig(
                SocketTime.zero(),
                new ReConfigChunk(List.of(new OutgoingSsnResetRequestParameter(
                        10, 3, new TransmissionSequenceNumber(11), List.of(new StreamId(1))))));

        // Should return cached success.
        assertEquals(
                ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                expectSentReconfigResponse(t.events(), t.association().options).result());
        // Should NOT trigger event again.
        SocketEvent event;
        while ((event = t.events().nextEvent()) != null) {
            if (event instanceof SocketEvent.IncomingStreamsReset) {
                fail("Unexpected IncomingStreamsReset event: " + event);
            }
        }
    }

    private static java.util.stream.Stream<Parameter> unsupportedRequests(int requestSeqNbr) {
        return java.util.stream.Stream.of(
                new AddOutgoingStreamsRequestParameter(requestSeqNbr, 16),
                new AddIncomingStreamsRequestParameter(requestSeqNbr, 16),
                new SsnTsnResetRequestParameter(requestSeqNbr));
    }

    @org.junit.jupiter.api.DisplayName("answers SSN/TSN Reset and Add Streams requests with Denied, again on a retransmission")
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("unsupportedRequestsAtTen")
    void unsupportedRequestIsDenied(Parameter request) {
        var t = createTestObjects(new TransmissionSequenceNumber(0), new TransmissionSequenceNumber(10));

        t.handler().handleReconfig(SocketTime.zero(), new ReConfigChunk(List.of(request)));
        var resp = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(10, resp.responseSeqNbr());
        assertEquals(ReconfigurationResponseParameter.Result.DENIED, resp.result());

        t.handler().handleReconfig(SocketTime.zero(), new ReConfigChunk(List.of(request)));
        var again = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(10, again.responseSeqNbr());
        assertEquals(ReconfigurationResponseParameter.Result.DENIED, again.result());

        // The denied request consumed its sequence number: the peer's next request is accepted.
        t.handler().handleReconfig(SocketTime.zero(), new ReConfigChunk(List.of(
                new IncomingSsnResetRequestParameter(11, List.of(new StreamId(1))))));
        var next = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(11, next.responseSeqNbr());
        assertEquals(ReconfigurationResponseParameter.Result.SUCCESS_NOTHING_TO_DO, next.result());
    }

    private static java.util.stream.Stream<Parameter> unsupportedRequestsAtTen() {
        return unsupportedRequests(10);
    }

    @org.junit.jupiter.api.DisplayName("answers an unsupported request with a bad sequence number as such")
    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.MethodSource("unsupportedRequestsAtTwenty")
    void unsupportedRequestWithBadSequenceNumber(Parameter request) {
        var t = createTestObjects(new TransmissionSequenceNumber(0), new TransmissionSequenceNumber(10));

        t.handler().handleReconfig(SocketTime.zero(), new ReConfigChunk(List.of(request)));
        var resp = expectSentReconfigResponse(t.events(), t.association().options);
        assertEquals(20, resp.responseSeqNbr());
        assertEquals(ReconfigurationResponseParameter.Result.ERROR_BAD_SEQUENCE_NUMBER, resp.result());
    }

    private static java.util.stream.Stream<Parameter> unsupportedRequestsAtTwenty() {
        return unsupportedRequests(20);
    }

    /**
     * {@return the reset events of the queue, dropping every other event}
     */
    private static List<SocketEvent> drainResetOutcomes(Events events) {
        var outcomes = new ArrayList<SocketEvent>();
        SocketEvent event;
        while ((event = events.nextEvent()) != null) {
            if (event instanceof SocketEvent.StreamsResetFailed || event instanceof SocketEvent.StreamsResetPerformed) {
                outcomes.add(event);
            }
        }
        return outcomes;
    }

    /**
     * Answers the current request "In progress" and lets its retry timer fire, {@code times} times.
     */
    private static List<SocketEvent> answerInProgress(TestObjects t, int reqSeqNbr, int times) {
        var outcomes = new ArrayList<SocketEvent>();
        var now = SocketTime.zero();
        for (var answer = 0; answer < times; answer++) {
            t.handler().handleReconfig(now, new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                    reqSeqNbr, ReconfigurationResponseParameter.Result.IN_PROGRESS, Optional.empty()))));
            outcomes.addAll(drainResetOutcomes(t.events()));
            if (!(t.association().tcb().currentResetRequest() instanceof ResetRequest.Deferred)) {
                break;
            }
            now = now.plus(t.association().tcb().rto().rto());
            t.handler().handleReconfigTimeout(now);
            outcomes.addAll(drainResetOutcomes(t.events()));
        }
        return outcomes;
    }

    @Test
    void resetKeepsRetryingInProgressAfterThePeerAcknowledgedTheData() throws Exception {
        var t = createTestObjects(new TransmissionSequenceNumber(0), new TransmissionSequenceNumber(10));

        // Nothing was ever sent, so the peer has every DATA chunk the request covers; it may
        // still defer the reset and perform it later, so the request is retried, never failed
        t.handler().resetStreams(SocketTime.zero(), List.of(new StreamId(1)));
        var req = expectSentResetRequest(t.events(), t.association().options);

        assertEquals(List.of(), answerInProgress(t, req.requestSeqNbr(), 50));
        assertInstanceOf(ResetRequest.Inflight.class, t.association().tcb().currentResetRequest());

        t.handler().handleReconfig(SocketTime.zero(), new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                req.requestSeqNbr(), ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED, Optional.empty()))));
        assertEquals(List.of(new SocketEvent.StreamsResetPerformed(List.of(new StreamId(1)))),
                drainResetOutcomes(t.events()));
        assertEquals(new ResetRequest.None(), t.association().tcb().currentResetRequest());

        // The next reset gets a request of its own, with the next sequence number
        t.handler().resetStreams(SocketTime.zero(), List.of(new StreamId(2)));
        var next = expectSentResetRequest(t.events(), t.association().options);
        assertEquals(List.of(new StreamId(2)), next.streams());
        assertEquals(req.requestSeqNbr() + 1, next.requestSeqNbr());
    }

    @Test
    void resetKeepsRetryingInProgressWhileTheDataItCoversIsUnacknowledged() throws Exception {
        var t = createTestObjects(new TransmissionSequenceNumber(0), new TransmissionSequenceNumber(10));

        t.association().sendQueue.add(SocketTime.zero(),
                new Message(new StreamId(1), new PayloadProtocolId(53), ByteBuffer.wrap(bytes("data"))),
                SendOptions.defaults());
        t.association().sendBufferedPackets(SocketTime.zero());
        t.handler().resetStreams(SocketTime.zero(), List.of(new StreamId(1)));
        OutgoingSsnResetRequestParameter req = null;
        SocketEvent event;
        while (req == null && (event = t.events().nextEvent()) != null) {
            if (event instanceof SocketEvent.SendPacket(var packetBytes)) {
                for (var chunk : SctpPacket.fromBytes(packetBytes, t.association().options).chunks()) {
                    if (chunk instanceof ReConfigChunk(var parameters)
                            && parameters.getFirst() instanceof OutgoingSsnResetRequestParameter request) {
                        req = request;
                    }
                }
            }
        }
        assertNotNull(req, "expected a reset request");
        assertEquals(new TransmissionSequenceNumber(0), req.senderLastAssignedTsn());

        // The peer has not acknowledged TSN 0, so deferring is what RFC 6525 asks of it
        assertEquals(List.of(), answerInProgress(t, req.requestSeqNbr(), 50));
        assertInstanceOf(ResetRequest.Inflight.class, t.association().tcb().currentResetRequest());
    }

    @Test
    void resetRequestListsNoMoreStreamsThanFitInAPacket() throws Exception {
        var t = createTestObjects(new TransmissionSequenceNumber(0), new TransmissionSequenceNumber(10));
        var options = t.association().options;

        var requested = new ArrayList<StreamId>();
        for (var id = 0; id < 2000; id++) {
            requested.add(new StreamId(id));
        }
        t.handler().resetStreams(SocketTime.zero(), requested);

        var reset = new ArrayList<StreamId>();
        var requests = 0;
        while (reset.size() < requested.size()) {
            assertTrue(requests < requested.size(), "the reset made no progress");
            byte[] packet = null;
            SocketEvent event;
            while (packet == null && (event = t.events().nextEvent()) != null) {
                if (event instanceof SocketEvent.SendPacket(var bytes)) {
                    packet = bytes;
                }
            }
            assertNotNull(packet, "expected the next reset request");
            assertTrue(packet.length <= options.mtu(),
                    "a packet of " + packet.length + " bytes exceeds the MTU of " + options.mtu());
            var req = (OutgoingSsnResetRequestParameter) ((ReConfigChunk) SctpPacket.fromBytes(packet, options)
                    .chunks().getFirst()).parameters().getFirst();
            requests++;
            t.handler().handleReconfig(SocketTime.zero(), new ReConfigChunk(List.of(new ReconfigurationResponseParameter(
                    req.requestSeqNbr(), ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED,
                    Optional.empty()))));
            reset.addAll(req.streams());
        }
        assertTrue(requests > 1, "2000 streams cannot fit one request");
        reset.sort(Comparator.comparingInt(StreamId::value));
        assertEquals(requested, reset);
    }
}
