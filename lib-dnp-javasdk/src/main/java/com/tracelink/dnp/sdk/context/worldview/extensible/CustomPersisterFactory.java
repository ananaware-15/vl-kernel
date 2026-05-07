package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.context.ModuleContext;

/**
 * Creates runtime custom persister implementations from module definition
 * entries.
 */
public class CustomPersisterFactory {
    private final ContextLogger logger;

    /**
     * Creates a factory with a logger for persister creation tracing.
     *
     * @param logger the logger to use for debug output
     */
    public CustomPersisterFactory(ContextLogger logger) {
        this.logger = logger;
    }

    /**
     * Creates a runtime custom persister from the configured definition.
     *
     * @param config the module definition entry
     * @param moduleContext the owning module context
     * @param coordinator the polyglot coordinator for JavaScript persisters
     * @return the runtime custom persister
     */
    public CustomPersister create(com.tracelink.dnp.sdk.models.moduledef.CustomPersisterDefinition config,
                                  ModuleContext moduleContext,
                                  ApplicationCoordinator coordinator) {
        String ref = config.getPersister();
        logger.debug("Creating custom persister for type {} using reference {}", config.getType(), ref);

        if (isJavaScript(ref)) {
            logger.debug("Creating JavaScript custom persister for type {}", config.getType());
            return new JsCustomPersisterAdapter(moduleContext, coordinator, ref);
        }

        try {
            Class<?> clazz = moduleContext.getModuleClassLoader().loadClass(ref);
            logger.debug("Creating Java custom persister for type {} with class {}",
                    config.getType(), clazz.getName());
            return (CustomPersister) clazz.getDeclaredConstructor().newInstance();
        } catch (ReflectiveOperationException | ClassCastException ex) {
            throw new IllegalStateException("Failed to create custom persister: " + ref, ex);
        }
    }

    private boolean isJavaScript(String ref) {
        return ref != null && (ref.endsWith(".js") || ref.endsWith(".mjs"));
    }
}
