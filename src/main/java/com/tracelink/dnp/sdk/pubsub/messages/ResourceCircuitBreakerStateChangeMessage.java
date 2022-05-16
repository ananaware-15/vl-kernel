package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;

public class ResourceCircuitBreakerStateChangeMessage extends CircuitBreakerStateChangeMessage {

    static final String CULMINATION_STATE_KEY = "culminationState";

    /**
     * Convert JsonObject message data into ResourceCircuitBreakerChangeMessage.
     *
     * @param data - Message data
     * @return ResourceCircuitBreakerChangeMessage
     */
    public static ResourceCircuitBreakerStateChangeMessage fromData(JsonObject data) {
        CircuitBreakerStateChangeMessage baseChangeMessage = CircuitBreakerStateChangeMessage.fromData(data);

        return new ResourceCircuitBreakerStateChangeMessage(
                baseChangeMessage.getCircuitBreakerName(),
                baseChangeMessage.getPreviousStateString(),
                baseChangeMessage.getCurrentStateString(),
                data.getString(CULMINATION_STATE_KEY));
    }

    public ResourceCircuitBreakerStateChangeMessage(String circuitBreakerName,
                                                    CircuitBreaker.State previousState,
                                                    CircuitBreaker.State currentState,
                                                    CircuitBreaker.State culminationState) {
        this(circuitBreakerName, previousState.name(), currentState.name(), culminationState.name());
    }

    private ResourceCircuitBreakerStateChangeMessage(String circuitBreakerName,
                                                     String previousState,
                                                     String currentState,
                                                     String culminationState) {
        super(circuitBreakerName, previousState, currentState);
        put(CULMINATION_STATE_KEY, culminationState);
    }

    public CircuitBreaker.State getCulminationState() {
        return CircuitBreaker.State.valueOf(getString(CULMINATION_STATE_KEY));
    }
}
