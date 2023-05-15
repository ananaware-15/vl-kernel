package com.tracelink.dnp.sdk.circuitbreaker;

public enum TLCircuitBreakerType {
    RESOURCE("resource"),
    HANDLER("handler"),
    MODULE_HEALTH("health"),
    MODULE_START("start");

    private final String name;

    TLCircuitBreakerType(String name) {
        this.name = name;
    }

    public String getName() {
        return name;
    }
}
