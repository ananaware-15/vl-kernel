/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.utils;

import java.util.HashMap;
import java.util.Map;

/**
 * Holds all necessary information needed to instantiate common event handlers
 */
public class CommonEventHandlerHelper {
    private Map<TransitionKey, Object> conditions;
    private Map<TransitionKey, Object> transitions;

    /**
     * Instantiates a new Common event handler helper.
     */
    public CommonEventHandlerHelper() {
        this.conditions = new HashMap<>();
        this.transitions = new HashMap<>();
    }

    /**
     * Gets conditions.
     *
     * @return the conditions
     */
    public Map<TransitionKey, Object> getConditions() {
        return conditions;
    }

    /**
     * Gets transitions.
     *
     * @return the transitions
     */
    public Map<TransitionKey, Object> getTransitions() {
        return transitions;
    }

    /**
     * Sets transitions.
     *
     * @param transitions the transitions
     */
    public void setTransitions(Map<TransitionKey, Object> transitions) {
        this.transitions = transitions;
    }

    /**
     * Sets conditions.
     *
     * @param conditions the conditions
     */
    public void setConditions(Map<TransitionKey, Object> conditions) {
        this.conditions = conditions;
    }

    /**
     * With conditions common event handler helper.
     *
     * @param conditions the conditions
     * @return the common event handler helper
     */
    public CommonEventHandlerHelper withConditions(Map<TransitionKey, Object> conditions) {
        setConditions(conditions);
        return this;
    }

    /**
     * With transitions common event handler helper.
     *
     * @param transitions the transitions
     * @return the common event handler helper
     */
    public CommonEventHandlerHelper withTransitions(Map<TransitionKey, Object> transitions) {
        setTransitions(transitions);
        return this;
    }
}
