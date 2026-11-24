package com.github.auties00.sctp.receive;

import com.github.auties00.sctp.packet.DataFragment;

/**
 * Thrown by {@link IntervalList#add(ReassemblyKey, DataFragment)} when a message being reassembled
 * grows past the maximum message size. It carries no message or stack trace: the reassembly queue
 * catches it and the association is aborted.
 */
final class MessageTooLargeException extends RuntimeException {
    /**
     * The only instance.
     */
    static final MessageTooLargeException INSTANCE = new MessageTooLargeException();

    private MessageTooLargeException() {
        super(null, null, false, false);
    }
}
