/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.handlers.conditions.TLCondition;
import com.tracelink.dnp.sdk.handlers.conditions.ConditionKey;

import java.util.Map;

/**
 * Holds all necessary information needed to instantiate common event handlers
 */
public class CommonEventHandlerHelper {

    private Map<ConditionKey, Class> conditions;

    /**
     * Instantiates a new Common event handler helper.
     */
    public CommonEventHandlerHelper() {
    }

    /**
     * Instantiates a new Common event handler helper.
     *
     * @param conditions the conditions
     */
    public CommonEventHandlerHelper(Map<ConditionKey, Class> conditions) {
        this.conditions = conditions;
    }

    /**
     * Gets conditions.
     *
     * @return the conditions
     */
    public Map<ConditionKey, Class> getConditions() {
        return conditions;
    }

    /**
     * Sets conditions.
     *
     * @param conditions the conditions
     */
    public void setConditions(Map<ConditionKey, Class> conditions) {
        this.conditions = conditions;
    }
}
