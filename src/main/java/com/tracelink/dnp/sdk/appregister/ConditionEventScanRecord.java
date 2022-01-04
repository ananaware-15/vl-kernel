package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.moduledef.ConditionEventHandlerInfo;
import com.tracelink.dnp.utils.parser.Json;

public class ConditionEventScanRecord implements HandlerScanRecord<ConditionEventHandlerInfo> {
    private final ConditionEventHandlerInfo conditionEventHandlerInfo;

    public ConditionEventScanRecord(ConditionEventHandlerInfo conditionEventHandlerInfo) {
        this.conditionEventHandlerInfo = conditionEventHandlerInfo;
    }

    public ConditionEventHandlerInfo getHandlerInfo() {
        return conditionEventHandlerInfo;
    }

    @Override
    public String toString() {
        return Json.encode(conditionEventHandlerInfo).orElse("{}");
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
