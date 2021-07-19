package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;

/**
 * Data object for messages on topic VerticleTopic.FILE_CONTENTS_CHANGE
 */
public class FileContentsChangeMessage extends JsonObject {

    private static final String KEY = "filename";

    public static FileContentsChangeMessage fromData(JsonObject data) {
        return new FileContentsChangeMessage(data.getString(KEY));
    }

    public FileContentsChangeMessage(String filename) {
        put(KEY, filename);
    }

    public String getFilename() {
        return getString(KEY);
    }
}
