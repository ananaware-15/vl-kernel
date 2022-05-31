package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;

import java.util.Set;
import java.util.function.Consumer;

public class TLCircuitBreakerBuilder<B extends TLCircuitBreakerBuilder<B>> {

    private String name;
    private CircuitBreakerConfig.Builder configBuilder;
    private TLCircuitBreakerType type;
    private Set<String> dependsOn;
    private ContextLogger logger;
    private Consumer<TLCircuitBreaker> closeCallback;

    public TLCircuitBreakerBuilder() {
    }

    public String getName() {
        return name;
    }

    public B withName(String name) {
        this.name = name;
        return self();
    }

    public CircuitBreakerConfig.Builder getConfigBuilder() {
        return configBuilder;
    }

    public B withConfigBuilder(CircuitBreakerConfig.Builder configBuilder) {
        this.configBuilder = configBuilder;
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

    public Consumer<TLCircuitBreaker> getCloseCallback() {
        return closeCallback;
    }

    public B withCloseCallback(Consumer<TLCircuitBreaker> closeCallback) {
        this.closeCallback = closeCallback;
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
