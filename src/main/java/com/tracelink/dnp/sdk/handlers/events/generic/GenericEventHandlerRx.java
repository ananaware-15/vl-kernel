package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;

public abstract class GenericEventHandlerRx extends DnpEventHandlerRx<GenericTLObject, GenericTLObject> {

    protected final String dataObject;
    protected final String schemaId;
    protected final int schemaVersion;
    private final DataObjectEventType eventType;
    private final String input;
    private final String output;

    GenericEventHandlerRx(String dataObject, DataObjectEventType eventType) {
        this.dataObject = dataObject;
        this.schemaId = Try.of(() -> StringUtils.substringBeforeLast(dataObject, ":v")).orElse("");
        this.schemaVersion = Try.of(() -> StringUtils.substringAfterLast(dataObject, ":v"))
                .map(Integer::parseInt)
                .orElse(1);
        this.eventType = eventType;
        this.input = EventUtils.constructRequestEvent(dataObject, eventType);
        this.output = EventUtils.constructResponseEvent(dataObject, eventType);
    }

    public String getDataObject() {
        return dataObject;
    }

    public DataObjectEventType getEventType() {
        return eventType;
    }

    public String getInput() {
        return input;
    }

    public String getOutput() {
        return output;
    }

    public String getSchemaId() { return schemaId; }

    protected void logError(DnpContextRx context, Throwable ex) {
        context.log().error("Failed to perform generic " + eventType + " operation on " + dataObject, ex);
    }
}
