package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;

public class JsConditionEventScanRecord implements JsScanRecord {
    private final ConditionEventHandlerInfo conditionEventHandlerInfo;

    public JsConditionEventScanRecord(ConditionEventHandlerInfo conditionEventHandlerInfo) {
        this.conditionEventHandlerInfo = conditionEventHandlerInfo;
    }

    public ConditionEventHandlerInfo getConditionEventHandlerInfo() {
        return conditionEventHandlerInfo;
    }
}
