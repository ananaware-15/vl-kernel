package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.TransitionEventHandler;

public class JsTransitionEventScanRecord implements JsScanRecord {
    private final TransitionEventHandler transitionEventHandlerInfo;

    public JsTransitionEventScanRecord(TransitionEventHandler transitionEventHandlerInfo) {
        this.transitionEventHandlerInfo = transitionEventHandlerInfo;
    }

    public TransitionEventHandler getTransitionEventHandlerInfo() {
        return transitionEventHandlerInfo;
    }
}
