/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.annotations;

import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;

import java.util.List;
import java.util.Map;

/**
 * A wrapper class to carry different types scanned classes
 */
public class ScanResultHelper {
    Map<Class, List<Class>> eventHandlersMap;
    Map<Class, List<Class>> messageHandlersMap;
    Map<Class, List<Class>> modulesMap;
    Map<Class, CommonEventHandlerHelper> commonHandlerInfo;

    public ScanResultHelper withEventHandlersMap(Map<Class, List<Class>> eventHandlersMap) {
        this.eventHandlersMap = eventHandlersMap;
        return this;
    }

    public ScanResultHelper withMessageHandlersMap(Map<Class, List<Class>> messageHandlersMap) {
        this.messageHandlersMap = messageHandlersMap;
        return this;
    }

    public ScanResultHelper withModulesMap(Map<Class, List<Class>> modulesMap) {
        this.modulesMap = modulesMap;
        return this;
    }

    public ScanResultHelper withCommonHandlerInfo(Map<Class, CommonEventHandlerHelper> conditionsMap) {
        this.commonHandlerInfo = conditionsMap;
        return this;
    }

    public Map<Class, List<Class>> getEventHandlersMap() {
        return eventHandlersMap;
    }

    public Map<Class, List<Class>> getMessageHandlersMap() {
        return messageHandlersMap;
    }

    public Map<Class, List<Class>> getModulesMap() {
        return modulesMap;
    }

    public Map<Class, CommonEventHandlerHelper> getCommonHandlerInfo() {
        return commonHandlerInfo;
    }
}
