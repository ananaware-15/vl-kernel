package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;

@JsClass(displayName = "MessageRetrialConfiguration")
public class MessageRetrialConfigurationJs {

    @JsProperty(type = Integer.class, name = "maxRetryCount", description = "Max retry count")
    public int maxRetryCount;

    @JsProperty(type = Long.class, name = "parkBackOffInSeconds", description = "Park back-off in seconds")
    public long parkBackOffInSeconds;
}
