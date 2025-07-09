package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;

public abstract class GenericEventHandlerRx extends DnpEventHandlerRx<GenericTLObject, GenericTLObject> {

    protected final String dataObject;
    protected final String schemaId;
    protected final String objectTypeName;
    protected final int schemaVersion;
    protected final DataObjectEventType eventType;
    private final String input;
    private final String output;

    GenericEventHandlerRx(String dataObject, DataObjectEventType eventType) {
        this.dataObject = dataObject;
        this.schemaId = EventUtils.convertDataObjectToSchemaId(dataObject);
        this.schemaVersion = EventUtils.extractSchemaVersionFromDataObject(dataObject);
        this.eventType = eventType;
        this.input = EventUtils.constructRequestEvent(dataObject, eventType);
        this.output = EventUtils.constructResponseEvent(dataObject, eventType);
        this.objectTypeName = EventUtils.convertSchemaIdToObjectTypeName(schemaId);
    }

    public String getDataObject() {
        return dataObject;
    }

    public String getObjectTypeName() {
        return objectTypeName;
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

    protected void logError(DnpContextRx context, Throwable ex) {
        context.log().error("Failed to perform " + eventType + " operation for " + dataObject, ex);
    }

    public boolean isDisableTranslation() {
        return true;
    }

    public boolean isDisableLinking() {
        return false;
    }
}
