package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Optional;

public abstract class BaseMessage extends JsonObject {

    protected BaseMessage(JsonObject source) {
        Optional.ofNullable(source).ifPresent(this::mergeIn);
    }

    /**
     * Get the publish timestamp.
     *
     * @return Timestamp, or 0 if not set
     */
    public long getPublishTimestamp() {
        return MessageHelper.getPublishTimestamp(this);
    }
}
