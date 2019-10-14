package com.tracelink.dnp.sdk.database.worldview.util;

import io.vertx.core.json.Json;

import java.util.Map;

public class JsonProcessor {

    public String toJson(String string) {
        return Json.encode(Json.decodeValue(string, Map.class));
    }
}
