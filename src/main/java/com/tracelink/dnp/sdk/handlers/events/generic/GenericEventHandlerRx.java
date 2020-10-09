package com.tracelink.dnp.sdk.handlers.events.generic;

import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.handlers.events.js.JsTLObject;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.EventUtils.DataObjectEventType;

abstract class GenericEventHandlerRx extends DnpEventHandlerRx<JsTLObject, JsTLObject> {

    private final String input;
    private final String output;

    GenericEventHandlerRx(String objectType, DataObjectEventType eventType) {
        this.input = EventUtils.constructRequestEvent(objectType, eventType);
        this.output = EventUtils.constructResponseEvent(objectType, eventType);
    }

    public String getInput() {
        return input;
    }

    public String getOutput() {
        return output;
    }
}
