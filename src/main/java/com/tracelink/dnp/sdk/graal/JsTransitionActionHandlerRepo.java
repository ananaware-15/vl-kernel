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
 * Has a static map of all javascript transition handlers.
 */
public class JsTransitionActionHandlerRepo {
    private static Map<TransitionKey, JsTransitionActionHandler> jsTransitionActionHandlers = new HashMap<>();

    /**
     * Gets js transition action handlers.
     *
     * @return the js transition action handlers
     */
    public static Map<TransitionKey, JsTransitionActionHandler> getJsTransitionActionHandlers() {
        return jsTransitionActionHandlers;
    }

    /**
     * Sets js transition action handlers.
     *
     * @param jsTransitionActionHandlers the js transition action handlers
     */
    public static void setJsTransitionActionHandlers(
            Map<TransitionKey, JsTransitionActionHandler> jsTransitionActionHandlers) {
        JsTransitionActionHandlerRepo.jsTransitionActionHandlers = jsTransitionActionHandlers;
    }

    /**
     * Put js transition action handler.
     *
     * @param key   the key
     * @param value the value
     */
    public static void putJsTransitionActionHandler(TransitionKey key, JsTransitionActionHandler value) {
        jsTransitionActionHandlers.put(key, value);
    }

    /**
     * Gets js transition action handler.
     *
     * @param key the key
     * @return the js transition action handler
     */
    public static JsTransitionActionHandler getJsTransitionActionHandler(TransitionKey key) {
        return jsTransitionActionHandlers.get(key);
    }
}
