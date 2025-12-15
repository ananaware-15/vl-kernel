package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.CircuitBreakerTransitionMonitor;

import java.util.List;

public class ApplicationContext {

    private final String applicationId;
    private final String applicationName;
    private final List<ModuleContext> modules = Lists.newArrayList();
    private final CircuitBreakerTransitionMonitor healthCheckMonitor = new CircuitBreakerTransitionMonitor();
    private final CircuitBreakerTransitionMonitor startupMonitor = new CircuitBreakerTransitionMonitor();

    /**
     * Construct ApplicationContext.
     *
     * @param moduleContext - Initial module context
     */
    public ApplicationContext(ModuleContext moduleContext) {
        this.applicationId = moduleContext.getApplicationId();
        this.applicationName = moduleContext.getApplicationName();
    }

    public String getApplicationId() {
        return applicationId;
    }

    public String getApplicationName() {
        return applicationName;
    }

    /**
     * Add a module to the application.
     *
     * @param moduleContext - Module context
     * @param messenger     - Messenger for the module
     */
    public void addModule(ModuleContext moduleContext, VerticleMessenger messenger) {
        modules.add(moduleContext);
        healthCheckMonitor.monitorModule(messenger);
        startupMonitor.monitorModule(messenger);
    }

    public void removeModule(ModuleContext moduleContext) {
        modules.remove(moduleContext);
    }

    public List<ModuleContext> getModules() {
        return modules;
    }

    public CircuitBreakerTransitionMonitor getHealthCheckMonitor() {
        return healthCheckMonitor;
    }

    public CircuitBreakerTransitionMonitor getStartupMonitor() {
        return startupMonitor;
    }

    public boolean isHealthy() {
        return healthCheckMonitor.isNoneOpen() && startupMonitor.isNoneOpen();
    }
}
