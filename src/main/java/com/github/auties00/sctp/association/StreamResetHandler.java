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

package com.github.auties00.sctp.association;

import com.github.auties00.sctp.ErrorKind;
import com.github.auties00.sctp.exception.ResetStreamsException;
import com.github.auties00.sctp.SocketEvent;
import com.github.auties00.sctp.timer.SocketTime;
import com.github.auties00.sctp.StreamId;
import com.github.auties00.sctp.packet.parameter.AddIncomingStreamsRequestParameter;
import com.github.auties00.sctp.packet.parameter.AddOutgoingStreamsRequestParameter;
import com.github.auties00.sctp.packet.parameter.IncomingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.OutgoingSsnResetRequestParameter;
import com.github.auties00.sctp.packet.parameter.Parameter;
import com.github.auties00.sctp.packet.chunk.ReConfigChunk;
import com.github.auties00.sctp.packet.parameter.ReconfigurationResponseParameter;
import com.github.auties00.sctp.packet.parameter.SsnTsnResetRequestParameter;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * The handler for stream reconfiguration: requesting outgoing stream resets, processing received
 * RE-CONFIG chunks and their parameters, and driving the reconfiguration timer.
 *
 * <p>The handler is constructed once per socket with the shared {@link Association}, on which all
 * mutable state lives; only {@code now} remains an explicit parameter.
 *
 * <p>See <a href="https://datatracker.ietf.org/doc/html/rfc6525">RFC 6525</a>.
 */
final class StreamResetHandler {
    /**
     * The "In progress" answers a reset request may receive after the peer acknowledged every
     * DATA chunk it covers before it fails: such an answer can still cross the acknowledgement on
     * the wire, so the first ones are retried, but a peer that keeps sending them is not deferring
     * for any reason RFC 6525 gives.
     */
    static final int MAX_UNWARRANTED_IN_PROGRESS_ANSWERS = 2;

    private final Association association;

    /**
     * Creates the stream reconfiguration handler of an association.
     *
     * @param association the shared association core
     */
    StreamResetHandler(Association association) {
        this.association = association;
    }

    /**
     * The result of validating a received re-configuration request sequence number against the
     * last processed one.
     */
    private enum ReqSeqNbrValidationResult {
        VALID,
        RETRANSMISSION,
        BAD_SEQUENCE_NUMBER
    }

    /**
     * Resets the provided outgoing streams: marks the streams
     * as ready to be reset in the send queue and tries to send buffered packets, which will send
     * the SSN reset request control message when the streams have no partially sent message.
     *
     * @param now             the current time
     * @param outgoingStreams the outgoing streams to reset
     * @throws ResetStreamsException.NotConnected if there is no established association
     * @throws ResetStreamsException.NotSupported if the peer does not support stream resetting
     */
    void resetStreams(SocketTime now,
                      List<StreamId> outgoingStreams) throws ResetStreamsException {
        var tcb = association.tcb();
        if (tcb == null) {
            throw new ResetStreamsException.NotConnected();
        }
        if (!tcb.capabilities().reconfig()) {
            throw new ResetStreamsException.NotSupported();
        }
        for (var streamId : outgoingStreams) {
            association.sendQueue.prepareResetStream(streamId);
        }

        // This will send the SSN reset request control messagae.
        association.sendBufferedPackets(now);
    }

    /**
     * Handles a received RE-CONFIG chunk: processes every
     * carried parameter, sends the collected responses in a single RE-CONFIG chunk, and tries to
     * send more buffered packets.
     *
     * <p>A chunk whose parameters are not one of the combinations of <a
     * href="https://datatracker.ietf.org/doc/html/rfc6525#section-3.1">RFC 6525, section 3.1</a>
     * is a protocol violation and is neither processed nor answered. Only the first RE-CONFIG of
     * a packet that carries a request is processed; the later ones are dropped, and their
     * senders retransmit them: answering each would turn one packet of small chunks into as many
     * outbound packets.
     *
     * @param now   the current time
     * @param chunk the received RE-CONFIG chunk
     */
    void handleReconfig(SocketTime now, ReConfigChunk chunk) {
        var tcb = association.tcb();
        if (tcb == null) {
            return;
        }

        if (!validate(chunk.parameters())) {
            return;
        }

        if (carriesRequest(chunk.parameters())
                && !association.claimReply(Association.Reply.RECONFIG_RESPONSE)) {
            association.events.add(new SocketEvent.Error(
                    ErrorKind.PROTOCOL_VIOLATION,
                    "Only one RE-CONFIG chunk carrying a request is processed per packet"));
            return;
        }

        var responses = new ArrayList<Parameter>();

        for (var parameter : chunk.parameters()) {
            switch (parameter) {
                case OutgoingSsnResetRequestParameter req ->
                        handleOutgoingResetRequest(tcb, req, responses);
                case IncomingSsnResetRequestParameter req ->
                        handleIncomingResetRequest(tcb, req, responses);
                case ReconfigurationResponseParameter resp ->
                        handleReconfigurationResponse(tcb, now, resp);
                case SsnTsnResetRequestParameter req ->
                        denyRequest(tcb, req.requestSeqNbr(), responses);
                case AddOutgoingStreamsRequestParameter req ->
                        denyRequest(tcb, req.requestSeqNbr(), responses);
                case AddIncomingStreamsRequestParameter req ->
                        denyRequest(tcb, req.requestSeqNbr(), responses);
                default -> {
                }
            }
        }

        // A performed reset replays the data deferred behind it, which may hold a message too large.
        if (association.dataHandler.abortIfMessageTooLarge(tcb)) {
            return;
        }

        if (!responses.isEmpty()) {
            association.events.add(new SocketEvent.SendPacket(
                    tcb.newPacket().add(new ReConfigChunk(responses)).build()));
            association.counters.packetSent();
        }

        // Note: Handling this response may result in outgoing stream resets finishing (either
        // successfully or with failure). If there still are pending streams that were waiting for
        // this request to finish, continue resetting them. Also, if a response was processed,
        // pending to-be-reset streams may now have become unpaused. Try to send more DATA chunks.
        association.sendBufferedPackets(now);
    }

    /**
     * Checks that the parameters of a received RE-CONFIG chunk are one of the combinations RFC
     * 6525 allows, reporting a protocol violation otherwise: one or two parameters, two only when
     * they are an Outgoing and an Incoming SSN Reset Request, an Add Outgoing and an Add Incoming
     * Streams Request, a Re-configuration Response and an Outgoing SSN Reset Request, or two
     * Re-configuration Responses. A pair is accepted in either order.
     *
     * @param parameters the parameters of the chunk
     * @return true if the chunk may be processed
     */
    private boolean validate(List<Parameter> parameters) {
        // From <https://datatracker.ietf.org/doc/html/rfc6525#section-3.1>:
        //
        //   Note that each RE-CONFIG chunk holds at least one parameter and at most two
        //   parameters. Only the following combinations are allowed: [...]
        String violation;
        switch (parameters.size()) {
            case 0 -> violation = "RE-CONFIG chunk must have at least one parameter";
            case 1 -> violation = switch (parameters.getFirst()) {
                case OutgoingSsnResetRequestParameter _,
                     IncomingSsnResetRequestParameter _,
                     SsnTsnResetRequestParameter _,
                     AddOutgoingStreamsRequestParameter _,
                     AddIncomingStreamsRequestParameter _,
                     ReconfigurationResponseParameter _ -> null;
                default -> "RE-CONFIG chunk carries an unknown parameter";
            };
            case 2 -> {
                var first = parameters.get(0);
                var second = parameters.get(1);
                if (first instanceof OutgoingSsnResetRequestParameter
                        && second instanceof OutgoingSsnResetRequestParameter) {
                    violation = "RE-CONFIG chunk must not have multiple Outgoing SSN Reset Request parameters";
                } else if (isAllowedPair(first, second) || isAllowedPair(second, first)) {
                    violation = null;
                } else {
                    violation = "RE-CONFIG chunk carries a combination of parameters RFC 6525 does not allow";
                }
            }
            default -> violation = "RE-CONFIG chunk must have at most two parameters, it has "
                    + parameters.size();
        }
        if (violation == null) {
            return true;
        }
        association.events.add(new SocketEvent.Error(ErrorKind.PROTOCOL_VIOLATION, violation));
        return false;
    }

    /**
     * Returns whether two parameters, in this order, are one of the pairs RFC 6525 allows in a
     * RE-CONFIG chunk.
     *
     * @param first  the first parameter
     * @param second the second parameter
     * @return true if the pair is allowed
     */
    private static boolean isAllowedPair(Parameter first, Parameter second) {
        return switch (first) {
            case OutgoingSsnResetRequestParameter _ ->
                    second instanceof IncomingSsnResetRequestParameter;
            case AddOutgoingStreamsRequestParameter _ ->
                    second instanceof AddIncomingStreamsRequestParameter;
            case ReconfigurationResponseParameter _ ->
                    second instanceof OutgoingSsnResetRequestParameter
                            || second instanceof ReconfigurationResponseParameter;
            default -> false;
        };
    }

    /**
     * Returns whether the parameters of a RE-CONFIG chunk carry a request, which is answered.
     *
     * @param parameters the parameters of the chunk
     * @return true if any parameter is not a Re-configuration Response
     */
    private static boolean carriesRequest(List<Parameter> parameters) {
        for (var parameter : parameters) {
            if (!(parameter instanceof ReconfigurationResponseParameter)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Handles a received Outgoing SSN Reset Request parameter,
     * adding the response parameter to {@code responses}.
     * A valid (or retransmitted "In Progress") request either resets the incoming streams
     * directly, or enters the deferred reset processing of
     * <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-5.2.2">RFC 6525, section
     * 5.2.2</a> when the sender's last assigned TSN has not yet been seen.
     *
     * @param tcb       the transmission control block of the association
     * @param req       the received request
     * @param responses the response parameters collected for the current RE-CONFIG chunk
     */
    private void handleOutgoingResetRequest(TransmissionControlBlock tcb,
                                            OutgoingSsnResetRequestParameter req,
                                            List<Parameter> responses) {
        var validationResult =
                validateReqSeqNbr(req.requestSeqNbr(), tcb.lastProcessedReqSeqNbr());

        if (validationResult == ReqSeqNbrValidationResult.BAD_SEQUENCE_NUMBER) {
            responses.add(new ReconfigurationResponseParameter(
                    req.requestSeqNbr(),
                    ReconfigurationResponseParameter.Result.ERROR_BAD_SEQUENCE_NUMBER,
                    Optional.empty()));
            return;
        }

        if (validationResult == ReqSeqNbrValidationResult.RETRANSMISSION
                && tcb.lastProcessedReqResult() != ReconfigurationResponseParameter.Result.IN_PROGRESS) {
            responses.add(new ReconfigurationResponseParameter(
                    req.requestSeqNbr(),
                    tcb.lastProcessedReqResult(),
                    Optional.empty()));
            return;
        }

        tcb.setLastProcessedReqSeqNbr(req.requestSeqNbr());
        if (req.senderLastAssignedTsn().compareTo(tcb.dataTracker().lastCumulativeAckedTsn()) > 0) {
            // From <https://datatracker.ietf.org/doc/html/rfc6525#section-5.2.2>:
            //
            //   E2: If the Sender's Last Assigned TSN is greater than the
            //   cumulative acknowledgment point, then the endpoint MUST enter
            //   "deferred reset processing".
            //
            //   [...] If the endpoint enters "deferred reset processing", it MUST
            //   put a Re-configuration Response Parameter into a RE-CONFIG chunk
            //   indicating "In progress" and MUST send the RE-CONFIG chunk.
            tcb.reassemblyQueue().enterDeferredReset(req.senderLastAssignedTsn(), req.streams());
            tcb.setLastProcessedReqResult(ReconfigurationResponseParameter.Result.IN_PROGRESS);
        } else {
            // From <https://datatracker.ietf.org/doc/html/rfc6525#section-5.2.2>:
            //
            //   E3: If no stream numbers are listed in the parameter, then all
            //   incoming streams MUST be reset to 0 as the next expected SSN. If
            //   specific stream numbers are listed, then only these specific
            //   streams MUST be reset to 0, and all other non-listed SSNs remain
            //   unchanged.
            //
            //   E4: Any queued TSNs (queued at step E2) MUST now be released and
            //   processed normally."
            tcb.reassemblyQueue().resetStreamsAndLeaveDeferredReset(req.streams());
            association.events.add(new SocketEvent.IncomingStreamsReset(req.streams()));
            tcb.setLastProcessedReqResult(ReconfigurationResponseParameter.Result.SUCCESS_PERFORMED);
        }
        responses.add(new ReconfigurationResponseParameter(
                req.requestSeqNbr(),
                tcb.lastProcessedReqResult(),
                Optional.empty()));
    }

    /**
     * Handles a received Incoming SSN Reset Request parameter,
     * adding the response parameter to {@code responses}.
     * As this implementation resets its outgoing streams as soon as the user requests it, there is
     * nothing to do; a valid or retransmitted request is answered with "Success - Nothing to do".
     *
     * @param tcb       the transmission control block of the association
     * @param req       the received request
     * @param responses the response parameters collected for the current RE-CONFIG chunk
     */
    private static void handleIncomingResetRequest(TransmissionControlBlock tcb,
                                                   IncomingSsnResetRequestParameter req,
                                                   List<Parameter> responses) {
        var validationResult =
                validateReqSeqNbr(req.requestSeqNbr(), tcb.lastProcessedReqSeqNbr());
        if (validationResult == ReqSeqNbrValidationResult.VALID
                || validationResult == ReqSeqNbrValidationResult.RETRANSMISSION) {
            responses.add(new ReconfigurationResponseParameter(
                    req.requestSeqNbr(),
                    ReconfigurationResponseParameter.Result.SUCCESS_NOTHING_TO_DO,
                    Optional.empty()));
            tcb.setLastProcessedReqSeqNbr(req.requestSeqNbr());
            tcb.setLastProcessedReqResult(ReconfigurationResponseParameter.Result.SUCCESS_NOTHING_TO_DO);
        } else {
            responses.add(new ReconfigurationResponseParameter(
                    req.requestSeqNbr(),
                    ReconfigurationResponseParameter.Result.ERROR_BAD_SEQUENCE_NUMBER,
                    Optional.empty()));
        }
    }

    /**
     * Answers a received request this implementation does not perform (SSN/TSN Reset, Add
     * Outgoing Streams or Add Incoming Streams) with "Denied", adding the response parameter to
     * {@code responses}. Every request must be answered, as
     * <a href="https://datatracker.ietf.org/doc/html/rfc6525#section-5.2">RFC 6525, section 5.2</a>
     * requires: an unanswered one is retransmitted by the peer until its error counter aborts the
     * association. A valid request consumes its sequence number like any other, so a
     * retransmission of it is answered with the same result and the peer's next request is
     * accepted.
     *
     * @param tcb           the transmission control block of the association
     * @param requestSeqNbr the Re-configuration Request Sequence Number of the request
     * @param responses     the response parameters collected for the current RE-CONFIG chunk
     */
    private static void denyRequest(TransmissionControlBlock tcb,
                                    int requestSeqNbr,
                                    List<Parameter> responses) {
        var result = switch (validateReqSeqNbr(requestSeqNbr, tcb.lastProcessedReqSeqNbr())) {
            case VALID -> {
                tcb.setLastProcessedReqSeqNbr(requestSeqNbr);
                tcb.setLastProcessedReqResult(ReconfigurationResponseParameter.Result.DENIED);
                yield ReconfigurationResponseParameter.Result.DENIED;
            }
            case RETRANSMISSION -> tcb.lastProcessedReqResult();
            case BAD_SEQUENCE_NUMBER -> ReconfigurationResponseParameter.Result.ERROR_BAD_SEQUENCE_NUMBER;
        };
        responses.add(new ReconfigurationResponseParameter(requestSeqNbr, result, Optional.empty()));
    }

    /**
     * Handles a received Re-configuration Response parameter: if it responds to the current
     * in-flight or
     * deferred outgoing reset request, the request is either committed ("Success"), deferred to be
     * retried with the same sequence number ("In Progress"), or rolled back (errors).
     *
     * @param tcb  the transmission control block of the association
     * @param now  the current time
     * @param resp the received response
     */
    private void handleReconfigurationResponse(TransmissionControlBlock tcb,
                                               SocketTime now,
                                               ReconfigurationResponseParameter resp) {
        var inflight = switch (tcb.currentResetRequest()) {
            case ResetRequest.Inflight(InflightResetRequest request) -> request;
            case ResetRequest.Deferred(InflightResetRequest request) -> request;
            default -> null;
        };
        if (inflight == null) {
            return;
        }
        if (resp.responseSeqNbr() == inflight.requestSequenceNumber()) {
            tcb.reconfigTimer().stop();

            tcb.setCurrentResetRequest(switch (resp.result()) {
                case SUCCESS_NOTHING_TO_DO, SUCCESS_PERFORMED -> {
                    association.events.add(new SocketEvent.StreamsResetPerformed(
                            inflight.request().streams()));
                    association.sendQueue.commitResetStreams();

                    yield new ResetRequest.None();
                }
                case IN_PROGRESS -> {
                    if (tcb.retransmissionQueue().lastCumulativeAckedTsn()
                            .compareTo(inflight.request().senderLastAssignedTsn()) >= 0
                            && tcb.countUnwarrantedInProgressAnswer() > MAX_UNWARRANTED_IN_PROGRESS_ANSWERS) {
                        // From <https://datatracker.ietf.org/doc/html/rfc6525#section-5.2.2>, a
                        // receiver defers a reset only while the Sender's Last Assigned TSN is above
                        // its cumulative acknowledgement point. The peer acknowledged that TSN and
                        // keeps deferring: retrying would block these streams, and every reset
                        // queued behind them, for as long as it keeps answering so.
                        association.events.add(new SocketEvent.StreamsResetFailed(
                                inflight.request().streams()));
                        association.sendQueue.rollbackResetStreams();
                        yield new ResetRequest.None();
                    }
                    tcb.reconfigTimer().setDuration(tcb.rto().rto());
                    tcb.reconfigTimer().start(now);

                    // Force this request to be sent again, but with the same req_seq_nbr.
                    yield new ResetRequest.Deferred(new InflightResetRequest(
                            inflight.requestSequenceNumber(),
                            inflight.request()));
                }
                case DENIED, ERROR_WRONG_SSN, ERROR_REQUEST_ALREADY_IN_PROGRESS,
                     ERROR_BAD_SEQUENCE_NUMBER -> {
                    association.events.add(new SocketEvent.StreamsResetFailed(
                            inflight.request().streams()));
                    association.sendQueue.rollbackResetStreams();

                    yield new ResetRequest.None();
                }
            });
        }
    }

    /**
     * Handles the stream reconfiguration timers. The
     * current state must carry a transmission control block.
     *
     * @param now the current time
     * @return {@code true} if any timer expired
     */
    boolean handleReconfigTimeout(SocketTime now) {
        var tcb = Objects.requireNonNull(association.tcb());
        if (!tcb.reconfigTimer().expire(now)) {
            return false;
        }

        switch (tcb.currentResetRequest()) {
            case ResetRequest.None _ ->
                    throw new IllegalStateException("unreachable");
            case ResetRequest.Prepared _ -> {
                // There is no outstanding request, but there is a prepared one. This means that
                // the receiver has previously responded "in progress", which resulted in
                // retrying the request (but with a new req_seq_nbr) after a while.
            }
            case ResetRequest.Inflight _ -> {
                // There is an outstanding request, which timed out while waiting for a
                // response.
                association.transmissionErrorCounter.increment();
            }
            case ResetRequest.Deferred(InflightResetRequest req) -> {
                // The request was deferred (received "In Progress"). This is not a
                // timeout, but just time to retry. Move back to Inflight.
                tcb.setCurrentResetRequest(new ResetRequest.Inflight(
                        new InflightResetRequest(
                                req.requestSequenceNumber(),
                                req.request())));
            }
        }
        if (!association.transmissionErrorCounter.isExhausted()) {
            tcb.reconfigTimer().setDuration(tcb.rto().rto());
            var builder = tcb.newPacket();
            tcb.addPreparedSsnResetRequest(builder);
            association.events.add(new SocketEvent.SendPacket(builder.build()));
            association.counters.packetSent();
        }
        return true;
    }

    /**
     * Validates a received re-configuration request sequence number against the last processed
     * one. The comparison uses wrapping unsigned 32-bit arithmetic.
     *
     * @param reqSeqNbr              the received request sequence number, as raw u32 bits
     * @param lastProcessedReqSeqNbr the last processed request sequence number, as raw u32 bits
     * @return the validation result
     */
    private static ReqSeqNbrValidationResult validateReqSeqNbr(int reqSeqNbr,
                                                               int lastProcessedReqSeqNbr) {
        if (reqSeqNbr == lastProcessedReqSeqNbr) {
            // From <https://datatracker.ietf.org/doc/html/rfc6525#section-5.2.1>:
            //
            //   If the received RE-CONFIG chunk contains at least one request and based on the
            //   analysis of the Re-configuration Request Sequence Numbers this is the last received
            //   RE-CONFIG chunk (i.e., a retransmission), the same RE-CONFIG chunk MUST to be sent
            //   back in response, as it was earlier.
            return ReqSeqNbrValidationResult.RETRANSMISSION;
        } else if (reqSeqNbr != lastProcessedReqSeqNbr + 1) { // wraps on overflow by design
            // Too old, too new, from wrong association etc.
            return ReqSeqNbrValidationResult.BAD_SEQUENCE_NUMBER;
        } else {
            return ReqSeqNbrValidationResult.VALID;
        }
    }
}
