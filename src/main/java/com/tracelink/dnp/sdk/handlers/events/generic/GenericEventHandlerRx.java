package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;

public abstract class GenericEventHandlerRx extends DnpEventHandlerRx<JsTLObject, JsTLObject> {

    protected final String objectType;
    protected final String schemaId;
    protected final int schemaVersion;
    private final DataObjectEventType eventType;
    private final String input;
    private final String output;

    GenericEventHandlerRx(String objectType, DataObjectEventType eventType) {
        this.objectType = objectType;
        this.schemaId = objectType + ".json";
        this.schemaVersion = Try.of(() -> StringUtils.substringAfterLast(objectType, ":v"))
                .map(Integer::parseInt)
                .orElse(1);
        this.eventType = eventType;
        this.input = EventUtils.constructRequestEvent(objectType, eventType);
        this.output = EventUtils.constructResponseEvent(objectType, eventType);
    }

    public String getInput() {
        return input;
    }

    public String getOutput() {
        return output;
    }

    protected void logError(DnpContextRx context, Throwable ex) {
        context.log().error("Failed to perform generic " + eventType + " operation on " + objectType, ex);
    }
}
