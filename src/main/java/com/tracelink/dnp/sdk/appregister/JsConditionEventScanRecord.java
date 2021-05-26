package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;
import com.tracelink.dnp.utils.parser.Json;

public class JsConditionEventScanRecord implements JsScanRecord {
    private final ConditionEventHandlerInfo conditionEventHandlerInfo;

    public JsConditionEventScanRecord(ConditionEventHandlerInfo conditionEventHandlerInfo) {
        this.conditionEventHandlerInfo = conditionEventHandlerInfo;
    }

    public ConditionEventHandlerInfo getConditionEventHandlerInfo() {
        return conditionEventHandlerInfo;
    }

    @Override
    public String toString() {
        return Json.encode(conditionEventHandlerInfo).orElse("{}");
    }
}
