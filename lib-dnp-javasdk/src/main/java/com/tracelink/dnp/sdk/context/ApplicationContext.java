package com.tracelink.dnp.sdk.context;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheckMonitor;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;

import java.util.List;

public class ApplicationContext {

    private final String applicationId;
    private final String applicationName;
    private final List<ModuleContext> modules = Lists.newArrayList();
    private final ApplicationHealthCheckMonitor healthCheckMonitor = new ApplicationHealthCheckMonitor();

    /**
     * Construct ApplicationContext.
     *
     * @param moduleContext - Initial module context
     */
    public ApplicationContext(ModuleContext moduleContext) {
        this.applicationId = moduleContext.getApplicationId();
        this.applicationName = moduleContext.getAppName();
    }

    public String getApplicationId() {
        return applicationId;
    }

    public String getApplicationName() {
        return applicationName;
    }

    public void addModule(ModuleContext moduleContext, VerticleMessenger messenger) {
        modules.add(moduleContext);
        healthCheckMonitor.monitorModule(messenger);
    }

    public void removeModule(ModuleContext moduleContext) {
        modules.remove(moduleContext);
    }

    public List<ModuleContext> getModules() {
        return modules;
    }

    public ApplicationHealthCheckMonitor getHealthCheckMonitor() {
        return healthCheckMonitor;
    }

    public boolean isHealthy() {
        return healthCheckMonitor.isHealthy();
    }
}
