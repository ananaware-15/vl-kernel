package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.common.pubsub.BaseMessage;
import com.tracelink.dnp.utils.parser.JsonObject;

/**
 * Data object for messages on topic VerticleTopic.FILE_CONTENTS_CHANGE
 */
public class FileContentsChangeMessage extends BaseMessage {

    private static final String KEY = "filename";

    public static FileContentsChangeMessage fromData(JsonObject data) {
        return new FileContentsChangeMessage(data, data.getString(KEY));
    }

    public FileContentsChangeMessage(String filename) {
        this(null, filename);
    }

    protected FileContentsChangeMessage(JsonObject source, String filename) {
        super(source);
        put(KEY, filename);
    }

    public String getFilename() {
        return getString(KEY);
    }
}
