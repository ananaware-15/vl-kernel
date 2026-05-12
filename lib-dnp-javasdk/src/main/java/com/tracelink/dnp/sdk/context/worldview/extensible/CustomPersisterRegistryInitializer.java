package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.sdk.utils.ModuleCollection;

import java.util.Optional;

/**
 * Builds and stores the module-scoped custom persister registry.
 */
public class CustomPersisterRegistryInitializer {
    private final ContextLogger logger;
    private final CustomPersisterFactory factory;

    /**
     * Creates an initializer with a logger for registry setup tracing.
     *
     * @param logger the logger to use for debug output
     */
    public CustomPersisterRegistryInitializer(ContextLogger logger) {
        this.logger = logger;
        this.factory = new CustomPersisterFactory(logger);
    }

    /**
     * Initializes the module-scoped custom persister registry from module
     * information.
     *
     * @param moduleContext the owning module context
     * @param moduleInformation the module definition information
     * @param coordinator the polyglot coordinator for JavaScript persisters
     * @return the initialized registry
     */
    public CustomPersisterRegistry initialize(ModuleContext moduleContext,
                                              ModuleInformation moduleInformation,
                                              ApplicationCoordinator coordinator) {
        CustomPersisterRegistry registry = new CustomPersisterRegistry(logger);
        logger.debug("Starting custom persister registry initialization for module {}",
                moduleContext.getModuleName());

        Optional.ofNullable(moduleInformation)
                .map(ModuleInformation::getCustomPersisters)
                .ifPresent(persisters -> persisters.forEach(config ->
                        registry.register(config.getType(), factory.create(config, moduleContext, coordinator))));

        ModuleCollection.addItems(moduleContext, registry);
        int count = moduleInformation == null || moduleInformation.getCustomPersisters() == null
                ? 0 : moduleInformation.getCustomPersisters().size();
        logger.debug("Completed custom persister registry initialization for module {} with {} persister(s)",
                moduleContext.getModuleName(), count);
        return registry;
    }
}
