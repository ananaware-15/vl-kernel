/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.handlers.conditions.ConditionKey;

import java.util.Map;

/**
 * Holds all necessary information needed to instantiate common event handlers
 */
public class CommonEventHandlerHelper {

    private Map<ConditionKey, Object> conditions;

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
    public CommonEventHandlerHelper(Map<ConditionKey, Object> conditions) {
        this.conditions = conditions;
    }

    /**
     * Gets conditions.
     *
     * @return the conditions
     */
    public Map<ConditionKey, Object> getConditions() {
        return conditions;
    }

    /**
     * Sets conditions.
     *
     * @param conditions the conditions
     */
    public void setConditions(Map<ConditionKey, Object> conditions) {
        this.conditions = conditions;
    }
}
