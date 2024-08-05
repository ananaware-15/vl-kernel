package com.tracelink.dnp.sdk.module;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.ApplicationCollection;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;

import java.util.concurrent.TimeUnit;

public class ModuleStartupMonitor {

    private final ModuleContext moduleContext;
    private final String name;
    private final TLToggleCircuitBreaker breaker;
    private final long startTime;

    /**
     * Construct ModuleStartupMonitor.
     *
     * @param moduleContext - Module context
     * @param registry      - Module circuit breaker registry
     */
    public ModuleStartupMonitor(ModuleContext moduleContext,
                                ModuleCircuitBreakerRegistry registry) {

        this.moduleContext = moduleContext;
        this.name = String.join(".",
                moduleContext.getApplicationName(),
                moduleContext.getModuleName(),
                moduleContext.getBuildName(),
                "moduleStart");

        this.breaker = registry.getCustomCircuitBreaker(name, TLCircuitBreakerType.MODULE_START,
                TLToggleCircuitBreaker.class, false);
        this.startTime = System.currentTimeMillis();

        ApplicationCollection.get(moduleContext).getStartupMonitor().addName(name);

        // Initialize to open state
        this.breaker.onError(0, TimeUnit.MILLISECONDS, new InternalServerErrorException("Initializing open"));
    }

    /**
     * Returns true if the startup breaker is healthy; false otherwise.
     *
     * @return true if the startup breaker is healthy; false otherwise
     */
    public boolean isHealthy() {
        return breaker.getState() == CircuitBreaker.State.CLOSED;
    }

    /**
     * Module startup complete.
     *
     * @param logger - Context logger
     */
    public void done(ContextLogger logger) {
        long diff = System.currentTimeMillis() - startTime;
        breaker.onSuccess(diff, TimeUnit.MILLISECONDS);
        breaker.getMetrics().recordStartup(diff, TimeUnit.MILLISECONDS);
        logger.info("Application module onStartup complete, took {} ms", diff);
        ApplicationCollection.get(moduleContext).getStartupMonitor().removeName(name);
    }
}
