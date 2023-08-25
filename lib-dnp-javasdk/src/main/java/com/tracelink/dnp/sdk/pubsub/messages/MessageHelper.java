package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;

public class MessageHelper {

    private static final String PUBLISH_TIMESTAMP = "_publishTimestamp";

    public static Long getPublishTimestamp(JsonObject data) {
        return data.getLong(PUBLISH_TIMESTAMP, 0L);
    }

    public static JsonObject setPublishTimestampNow(JsonObject data) {
        return data.put(PUBLISH_TIMESTAMP, System.currentTimeMillis());
    }

    public static JsonObject removePublishTimestamp(JsonObject data) {
        data.remove(PUBLISH_TIMESTAMP);
        return data;
    }
}
