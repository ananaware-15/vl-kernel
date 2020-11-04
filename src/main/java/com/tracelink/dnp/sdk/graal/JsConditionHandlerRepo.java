/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.utils.TransitionKey;

import java.util.HashMap;
import java.util.Map;

/**
 * Has a static map of all javascript condition handlers.
 */
public class JsConditionHandlerRepo {
    private static Map<TransitionKey, JsConditionHandler> jsConditionHandlers = new HashMap<>();

    /**
     * Gets js condition handlers.
     *
     * @return the js condition handlers
     */
    public static Map<TransitionKey, JsConditionHandler> getJsConditionHandlers() {
        return jsConditionHandlers;
    }

    /**
     * Sets js condition handlers.
     *
     * @param jsConditionHandlers the js condition handlers
     */
    public static void setJsConditionHandlers(
            Map<TransitionKey, JsConditionHandler> jsConditionHandlers) {
        JsConditionHandlerRepo.jsConditionHandlers = jsConditionHandlers;
    }

    /**
     * Put js condition handler.
     *
     * @param key   the key
     * @param value the value
     */
    public static void putJsConditionHandler(TransitionKey key, JsConditionHandler value) {
        jsConditionHandlers.put(key, value);
    }

    /**
     * Gets js condition handler.
     *
     * @param key the key
     * @return the js condition handler
     */
    public static JsConditionHandler getJsConditionHandler(TransitionKey key) {
        return jsConditionHandlers.get(key);
    }
}
