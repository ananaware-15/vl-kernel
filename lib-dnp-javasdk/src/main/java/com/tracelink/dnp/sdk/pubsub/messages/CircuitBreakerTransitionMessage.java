package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.common.pubsub.BaseMessage;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;

public class CircuitBreakerTransitionMessage extends BaseMessage {

    static final String NAME_KEY = "circuitBreakerName";
    static final String TYPE_KEY = "circuitBreakerType";
    static final String PREVIOUS_STATE_KEY = "previousState";
    static final String CURRENT_STATE_KEY = "currentState";

    /**
     * Convert JsonObject message data into CircuitBreakerChangeMessage.
     *
     * @param data - Message data
     * @return CircuitBreakerChangeMessage
     */
    public static CircuitBreakerTransitionMessage fromData(JsonObject data) {
        return new CircuitBreakerTransitionMessage(
                data,
                data.getString(NAME_KEY),
                data.getString(TYPE_KEY),
                data.getString(PREVIOUS_STATE_KEY),
                data.getString(CURRENT_STATE_KEY));
    }

    public CircuitBreakerTransitionMessage(String circuitBreakerName,
                                           TLCircuitBreakerType circuitBreakerType,
                                           CircuitBreaker.State previousState,
                                           CircuitBreaker.State currentState) {
        this(null, circuitBreakerName, circuitBreakerType.name(), previousState.name(), currentState.name());
    }

    protected CircuitBreakerTransitionMessage(JsonObject source,
                                              String circuitBreakerName,
                                              String circuitBreakerType,
                                              String previousState,
                                              String currentState) {
        super(source);
        put(NAME_KEY, circuitBreakerName);
        put(TYPE_KEY, circuitBreakerType);
        put(PREVIOUS_STATE_KEY, previousState);
        put(CURRENT_STATE_KEY, currentState);
    }

    public String getCircuitBreakerName() {
        return getString(NAME_KEY);
    }

    public TLCircuitBreakerType getCircuitBreakerType() {
        return TLCircuitBreakerType.valueOf(getString(TYPE_KEY));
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
