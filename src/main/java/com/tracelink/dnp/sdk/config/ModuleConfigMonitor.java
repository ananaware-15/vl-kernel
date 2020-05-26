package com.tracelink.dnp.sdk.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Consumer;

public class ModuleConfigMonitor {

    private static final Map<String, List<Consumer<Map<String, Object>>>> REGISTRY = Maps.newHashMap();

    /**
     * Register for configuration changes.
     *
     * @param moduleName     - Module name to monitor for config changes
     * @param onConfigChange - Callback to invoke when a config change occurs
     */
    public static synchronized void register(String moduleName, Consumer<Map<String, Object>> onConfigChange) {
        if (!REGISTRY.containsKey(moduleName)) {
            REGISTRY.put(moduleName, Lists.newArrayList());
        }

        REGISTRY.get(moduleName).add(onConfigChange);
    }

    /**
     * Notify consumers of a configuration change.
     *
     * @param moduleName - Module name which had the config change
     * @param configMap  - New configuration
     */
    public static void notify(String moduleName, Map<String, Object> configMap) {
        Optional.ofNullable(REGISTRY.get(moduleName))
                .ifPresent(list -> list.forEach(con -> con.accept(configMap)));
    }
}
