package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.common.pubsub.BaseMessage;
import com.tracelink.dnp.utils.parser.JsonObject;

public class HotReloadConfigMessage extends BaseMessage {

    private static final String ENABLE_KEY = "enable";

    public static HotReloadConfigMessage fromData(JsonObject data) {
        return new HotReloadConfigMessage(data, data.getBoolean(ENABLE_KEY));
    }

    public HotReloadConfigMessage(boolean enable) {
        this(null, enable);
    }

    protected HotReloadConfigMessage(JsonObject source, boolean enable) {
        super(source);
        put(ENABLE_KEY, enable);
    }

    public boolean isEnable() {
        return getBoolean(ENABLE_KEY);
    }
}
