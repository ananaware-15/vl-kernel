package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.concurrent.ConcurrentMap;

public class ApplicationCollection {

    private static final ConcurrentMap<String, ApplicationContext> CONTEXTS = Maps.newConcurrentMap();

    public static ApplicationContext get(ModuleContext moduleContext) {
        return CONTEXTS.computeIfAbsent(moduleContext.getApplicationId(), ign -> new ApplicationContext(moduleContext));
    }

    /**
     * Clear the context list.  For unit tests.
     */
    static void clear() {
        CONTEXTS.clear();
    }
}
