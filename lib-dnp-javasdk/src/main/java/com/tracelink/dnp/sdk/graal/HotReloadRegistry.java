package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.systemdebug.js.hotreload.HotReloadController;

import java.util.Map;
import java.util.Optional;

import static org.apache.commons.lang3.StringUtils.defaultString;

public class HotReloadRegistry {

    private static final HotReloadRegistry INSTANCE = new HotReloadRegistry();
    private final Map<String, HotReloadController> controllerMap = Maps.newHashMap();

    private HotReloadRegistry() {
    }

    /**
     * Register a HotReloadController.
     *
     * @param moduleContext - Module context
     * @param controller    - Controller to register
     */
    public static void registerController(ModuleContext moduleContext, HotReloadController controller) {
        INSTANCE.controllerMap.put(key(moduleContext), controller);
    }

    /**
     * Find a HotReloadController.
     *
     * @param moduleName   - Module name
     * @param manifestId   - Manifest ID
     * @return Optional.of(controller) if found; otherwise Optional.emtpy()
     */
    public static Optional<HotReloadController> getController(String moduleName,
                                                              String manifestId) {
        return Optional.ofNullable(INSTANCE.controllerMap.get(key(moduleName, manifestId)));
    }

    /**
     * Unregister a HotReloadController.
     *
     * @param moduleContext - Module context
     */
    public static void unregisterController(ModuleContext moduleContext) {
        INSTANCE.controllerMap.remove(key(moduleContext));
    }

    /**
     * Clear the internal map.  For unit tests only.
     */
    static void clear() {
        INSTANCE.controllerMap.clear();
    }

    private static String key(ModuleContext context) {
        return key(context.getModuleName(), context.getManifestId());
    }

    private static String key(String moduleName, String manifestId) {
        return moduleName + defaultString(manifestId);
    }
}
