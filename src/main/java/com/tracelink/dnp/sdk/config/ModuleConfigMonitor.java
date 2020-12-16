package com.tracelink.dnp.sdk.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.vertx.core.json.Json;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

public class ModuleConfigMonitor {

    private static final Map<Integer, List<Consumer<Map<String, Object>>>> REGISTRY = Maps.newHashMap();

    /**
     * Register for configuration changes.
     *
     * @param moduleContext  - Module to monitor for config changes
     * @param onConfigChange - Callback to invoke when a config change occurs
     */
    public static synchronized void register(ModuleContext moduleContext,
                                             Consumer<Map<String, Object>> onConfigChange) {
        Integer hashCode = moduleContext.moduleHash();
        System.out.println("**** ModuleConfigMonitor register " + context(moduleContext));
        if (!REGISTRY.containsKey(hashCode)) {
            REGISTRY.put(hashCode, Lists.newArrayList());
        }

        REGISTRY.get(hashCode).add(onConfigChange);
    }

    /**
     * Notify consumers of a configuration change.
     *
     * @param moduleContext - Module which had the config change
     * @param configMap     - New configuration
     */
    public static void notify(ModuleContext moduleContext, Map<String, Object> configMap) {
        System.out.println("**** ModuleConfigMonitor notify " + context(moduleContext)
                + " cfg=" + Json.encode(configMap));
        Optional.ofNullable(REGISTRY.get(moduleContext.moduleHash()))
                .ifPresent(list -> list.forEach(con -> con.accept(configMap)));
    }

    private static String context(ModuleContext context) {
        return String.format("hash=%d ctx=%s", context.moduleHash(), context.toString());
    }
}
