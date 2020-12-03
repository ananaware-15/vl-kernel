package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;

public class JsTransitionEventScanRecord implements JsScanRecord {
    private final TransitionEventHandlerInfo transitionEventHandlerInfo;

    public JsTransitionEventScanRecord(TransitionEventHandlerInfo transitionEventHandlerInfo) {
        this.transitionEventHandlerInfo = transitionEventHandlerInfo;
    }

    public TransitionEventHandlerInfo getTransitionEventHandlerInfo() {
        return transitionEventHandlerInfo;
    }
}
