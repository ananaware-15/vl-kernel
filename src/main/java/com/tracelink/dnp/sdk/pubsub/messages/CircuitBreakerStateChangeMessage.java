package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;

public class CircuitBreakerStateChangeMessage extends JsonObject {

    static final String NAME_KEY = "circuitBreakerName";
    static final String PREVIOUS_STATE_KEY = "previousState";
    static final String CURRENT_STATE_KEY = "currentState";

    /**
     * Convert JsonObject message data into CircuitBreakerChangeMessage.
     *
     * @param data - Message data
     * @return CircuitBreakerChangeMessage
     */
    public static CircuitBreakerStateChangeMessage fromData(JsonObject data) {
        return new CircuitBreakerStateChangeMessage(data.getString(NAME_KEY),
                data.getString(PREVIOUS_STATE_KEY),
                data.getString(CURRENT_STATE_KEY));
    }

    public CircuitBreakerStateChangeMessage(String circuitBreakerName,
                                            CircuitBreaker.State previousState,
                                            CircuitBreaker.State currentState) {
        this(circuitBreakerName, previousState.name(), currentState.name());
    }

    protected CircuitBreakerStateChangeMessage(String circuitBreakerName,
                                               String previousState,
                                               String currentState) {
        put(NAME_KEY, circuitBreakerName);
        put(PREVIOUS_STATE_KEY, previousState);
        put(CURRENT_STATE_KEY, currentState);
    }

    public String getCircuitBreakerName() {
        return getString(NAME_KEY);
    }

    public CircuitBreaker.State getPreviousState() {
        return CircuitBreaker.State.valueOf(getPreviousStateString());
    }

    public CircuitBreaker.State getCurrentState() {
        return CircuitBreaker.State.valueOf(getCurrentStateString());
    }

    String getPreviousStateString() {
        return getString(PREVIOUS_STATE_KEY);
    }

    String getCurrentStateString() {
        return getString(CURRENT_STATE_KEY);
    }
}
