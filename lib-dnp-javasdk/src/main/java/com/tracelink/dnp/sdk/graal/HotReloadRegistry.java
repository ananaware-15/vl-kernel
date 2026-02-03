package com.tracelink.dnp.sdk.graal;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;

import java.util.Optional;
import java.util.concurrent.ConcurrentMap;

public class HotReloadRegistry {

    private static final HotReloadRegistry INSTANCE = new HotReloadRegistry();
    private final ConcurrentMap<String, HotReloadController> controllerMap = Maps.newConcurrentMap();

    private HotReloadRegistry() {
    }

    /**
     * Register a HotReloadController.
     *
     * @param moduleContext - Module context
     * @param controller    - Controller to register
     * @param logger        - Context logger
     */
    public static void registerController(ModuleContext moduleContext,
                                          HotReloadController controller,
                                          ContextLogger logger) {
        String key = key(moduleContext);
        logger.info("Registering hot reload controller [{}]", key);
        INSTANCE.controllerMap.put(key, controller);
    }

    /**
     * Find a HotReloadController.
     *
     * @param moduleName - Module name
     * @param manifestId - Manifest ID
     * @param logger     - Context logger
     * @return Optional.of(controller) if found; otherwise Optional.emtpy()
     */
    public static Optional<HotReloadController> getController(String moduleName,
                                                              String manifestId,
                                                              ContextLogger logger) {
        String key = key(moduleName, manifestId);
        Optional<HotReloadController> controller = Optional.ofNullable(INSTANCE.controllerMap.get(key));
        if (controller.isEmpty()) {
            logger.warn("Failed to find hot reload controller [{}]", key);
        }
        return controller;
    }

    /**
     * Unregister a HotReloadController.
     *
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    public static void unregisterController(ModuleContext moduleContext, ContextLogger logger) {
        String key = key(moduleContext);
        logger.info("Unregistering hot reload controller [{}]", key);
        INSTANCE.controllerMap.remove(key);
    }

    /**
     * Clear the internal map.  For unit tests only.
     */
    @VisibleForTesting
    static void clear() {
        INSTANCE.controllerMap.clear();
    }

    private static String key(ModuleContext context) {
        return key(context.getModuleName(), context.getManifestId());
    }

    private static String key(String moduleName, String manifestId) {
        return moduleName + manifestId;
    }
}
