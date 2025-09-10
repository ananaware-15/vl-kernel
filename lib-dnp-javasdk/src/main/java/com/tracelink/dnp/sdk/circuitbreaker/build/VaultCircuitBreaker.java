package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sm.TLVaultProjectClient;
import io.vertx.core.http.RequestOptions;

public class VaultCircuitBreaker extends HttpCircuitBreaker {

    /**
     * Construct an VaultCircuitBreaker.
     *
     * @param builder - Circuit breaker builder
     */
    private VaultCircuitBreaker(TLCircuitBreakerBuilder<?> builder) {
        super(builder);
        RequestOptions requestOptions = new RequestOptions()
                .setHost(TLVaultProjectClient.VAULT_SERVER_HOST)
                .setPort(TLVaultProjectClient.VAULT_PORT_NUMBER)
                .setURI(TLVaultProjectClient.VAULT_HEALTH_PATH)
                .setTimeout(2000L);
        initCircuitBreaker(ResourceCircuitBreakerType.VAULT.name(), requestOptions);
    }

    public static TLCircuitBreakerBuilder<?> builder() {
        return new VaultCircuitBreakerBuilder();
    }

    public static class VaultCircuitBreakerBuilder extends TLCircuitBreakerBuilder<VaultCircuitBreakerBuilder> {

        VaultCircuitBreakerBuilder() {
        }

        @Override
        public TLCircuitBreaker build() {
            return new VaultCircuitBreaker(this);
        }
    }
}