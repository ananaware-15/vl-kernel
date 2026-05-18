package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.moduledef.CustomPersisterDefinition;

import java.nio.file.Files;
import java.nio.file.Path;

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
    public CustomPersister create(CustomPersisterDefinition config,
                                  ModuleContext moduleContext,
                                  ApplicationCoordinator coordinator) {
        String ref = config.getPersister();
        logger.debug("Creating custom persister for type {} using reference {}", config.getType(), ref);

        if (isJavaScript(ref)) {
            Path persisterPath = Path.of(moduleContext.getDeployedAt(), ref);
            if (!Files.isRegularFile(persisterPath)) {
                logger.error("Custom persister JavaScript file does not exist for type {}: configured path={}, "
                                + "resolved path={}",
                        config.getType(), ref, persisterPath);
                throw new IllegalStateException(String.format(
                        "Custom persister does not exist for type %s on provided ref path: %s",
                        config.getType(), ref));
            }
            logger.debug("Creating JavaScript custom persister for type {}", config.getType());
            return new JsCustomPersisterAdapter(moduleContext, coordinator, ref);
        }

        try {
            Class<?> clazz = moduleContext.getModuleClassLoader().loadClass(ref);
            logger.debug("Creating Java custom persister for type {} with class {}",
                    config.getType(), clazz.getName());
            return (CustomPersister) clazz.getDeclaredConstructor().newInstance();
        } catch (ClassNotFoundException ex) {
            logger.error(String.format("Custom persister Java class does not exist for type %s: class=%s",
                    config.getType(), ref), ex);
            throw new IllegalStateException(String.format(
                    "Custom persister does not exist for type %s on provided ref path: %s",
                    config.getType(), ref), ex);
        } catch (ReflectiveOperationException | ClassCastException ex) {
            throw new IllegalStateException(String.format(
                    "Failed to create custom persister for type %s: reference=%s",
                    config.getType(), ref), ex);
        }
    }

    private boolean isJavaScript(String ref) {
        return ref != null && (ref.endsWith(".js") || ref.endsWith(".mjs"));
    }
}
