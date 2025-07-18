package com.tracelink.dnp.sdk.authzclient.opa;

import com.tracelink.dnp.utils.parser.JsonObject;

public class HandlerVerificationContext extends JsonObject {
    private String eventHandlerName;

    /**
     * @return the fullyQualifiedEventName
     */
    public String getEventHandlerName() {
        return eventHandlerName;
    }

    /**
     * @param eventHandlerName the event handler name
     * @return this object
     */
    public HandlerVerificationContext withEventHandlerName(String eventHandlerName) {
        this.eventHandlerName = eventHandlerName;
        return this;
    }
}
