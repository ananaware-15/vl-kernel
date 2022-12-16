package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;

public class HotReloadConfigMessage extends JsonObject {

    private static final String ENABLE_KEY = "enable";

    public static HotReloadConfigMessage fromData(JsonObject data) {
        return new HotReloadConfigMessage(data.getBoolean(ENABLE_KEY));
    }

    public HotReloadConfigMessage(boolean enable) {
        put(ENABLE_KEY, enable);
    }

    public boolean isEnable() {
        return getBoolean(ENABLE_KEY);
    }
}
