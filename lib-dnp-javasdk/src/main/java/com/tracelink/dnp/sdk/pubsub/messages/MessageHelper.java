package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;

import java.util.Optional;

public class MessageHelper {

    private static final String PUBLISH_TIMESTAMP = "_publishTimestamp";

    /**
     * Get the publish timestamp.
     *
     * @param data - Message data
     * @return Timestamp, or 0 if not set
     */
    public static long getPublishTimestamp(JsonObject data) {
        return Optional.ofNullable(data)
                .map(d -> d.getLong(PUBLISH_TIMESTAMP, 0L))
                .orElse(0L);
    }

    /**
     * Set the publish timestamp to now.
     *
     * @param data - Message data
     * @return The given message data
     */
    public static JsonObject setPublishTimestampNow(JsonObject data) {
        return data.put(PUBLISH_TIMESTAMP, System.currentTimeMillis());
    }

    /**
     * Remove the publish timestamp from the message data.
     *
     * @param data - Message data
     * @return The given message data
     */
    public static JsonObject removePublishTimestamp(JsonObject data) {
        data.remove(PUBLISH_TIMESTAMP);
        return data;
    }
}
