package com.tracelink.dnp.sdk.graal;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugController;

import java.util.Optional;
import java.util.concurrent.ConcurrentMap;

public class RemoteDebugRegistry {

    private static final RemoteDebugRegistry INSTANCE = new RemoteDebugRegistry();
    private final ConcurrentMap<String, RemoteDebugController> controllerMap = Maps.newConcurrentMap();

    private RemoteDebugRegistry() {
    }

    /**
     * Register a RemoteDebugController.
     *
     * @param moduleContext - Module context
     * @param controller    - Controller to register
     * @param logger        - Context logger
     */
    public static void registerController(ModuleContext moduleContext,
                                          RemoteDebugController controller,
                                          ContextLogger logger) {
        String key = key(moduleContext);
        logger.info("Registering remote debug controller [{}]", key);
        INSTANCE.controllerMap.put(key, controller);
    }

    /**
     * Find a RemoteDebugController.
     *
     * @param moduleName - Module name
     * @param manifestId - Manifest ID
     * @param logger     - Context logger
     * @return Optional.of(controller) if found; otherwise Optional.emtpy()
     */
    public static Optional<RemoteDebugController> getController(String moduleName,
                                                                String manifestId,
                                                                ContextLogger logger) {
        String key = key(moduleName, manifestId);
        var controller = Optional.ofNullable(INSTANCE.controllerMap.get(key));
        if (controller.isEmpty()) {
            logger.warn("Failed to find remote debug controller [{}]", key);
        }
        return controller;
    }

    /**
     * Unregister a RemoteDebugController.
     *
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    public static void unregisterController(ModuleContext moduleContext, ContextLogger logger) {
        String key = key(moduleContext);
        logger.info("Unregistering remote debug controller [{}]", key);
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
