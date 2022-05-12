package com.tracelink.dnp.sdk.circuitbreaker;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;

import java.util.Set;

class TLCircuitBreakerBuilder<B extends TLCircuitBreakerBuilder<B>> {

    private String name;
    private CircuitBreakerConfig config;
    private TLCircuitBreakerType type;
    private Set<String> dependsOn;
    private ContextLogger logger;

    TLCircuitBreakerBuilder() {
    }

    public String getName() {
        return name;
    }

    public B withName(String name) {
        this.name = name;
        return self();
    }

    public CircuitBreakerConfig getConfig() {
        return config;
    }

    public B withConfig(CircuitBreakerConfig config) {
        this.config = config;
        return self();
    }

    public TLCircuitBreakerType getType() {
        return type;
    }

    public B withType(TLCircuitBreakerType type) {
        this.type = type;
        return self();
    }

    public Set<String> getDependsOn() {
        return dependsOn;
    }

    public B withDependsOn(Set<String> dependsOn) {
        this.dependsOn = dependsOn;
        return self();
    }

    public ContextLogger getLogger() {
        return logger;
    }

    public B withLogger(ContextLogger logger) {
        this.logger = logger;
        return self();
    }

    @SuppressWarnings("unchecked")
    private B self() {
        return (B) this;
    }

    public TLCircuitBreaker build() {
        return new TLCircuitBreaker(this);
    }
}
