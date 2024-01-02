package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Optional;

public abstract class BaseMessage extends JsonObject {

    protected BaseMessage(JsonObject source) {
        Optional.ofNullable(source).ifPresent(this::mergeIn);
    }

    /**
     * Get the sequence number.
     *
     * @return Sequence number, or 0 if not set
     */
    public long getSequenceNumber() {
        return MessageHelper.getSequenceNumber(this);
    }
}
