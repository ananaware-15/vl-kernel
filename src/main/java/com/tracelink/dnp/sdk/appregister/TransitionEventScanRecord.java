package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.moduledef.TransitionEventHandlerInfo;
import com.tracelink.dnp.utils.parser.Json;

public class TransitionEventScanRecord implements HandlerScanRecord<TransitionEventHandlerInfo> {
    private final TransitionEventHandlerInfo transitionEventHandlerInfo;

    public TransitionEventScanRecord(TransitionEventHandlerInfo transitionEventHandlerInfo) {
        this.transitionEventHandlerInfo = transitionEventHandlerInfo;
    }

    public TransitionEventHandlerInfo getHandlerInfo() {
        return transitionEventHandlerInfo;
    }

    @Override
    public String toString() {
        return Json.encode(transitionEventHandlerInfo).orElse("{}");
    }

    @SuppressWarnings("EqualsWhichDoesntCheckParameterClass")
    @Override
    public boolean equals(Object other) {
        return isEqual(other);
    }

    @Override
    public int hashCode() {
        return getHashCode();
    }
}
