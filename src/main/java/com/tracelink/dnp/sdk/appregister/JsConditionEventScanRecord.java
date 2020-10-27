package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.ConditionEventHandler;

public class JsConditionEventScanRecord implements JsScanRecord {
    private final ConditionEventHandler conditionEventHandlerInfo;

    public JsConditionEventScanRecord(ConditionEventHandler conditionEventHandlerInfo) {
        this.conditionEventHandlerInfo = conditionEventHandlerInfo;
    }

    public ConditionEventHandler getConditionEventHandlerInfo() {
        return conditionEventHandlerInfo;
    }
}
