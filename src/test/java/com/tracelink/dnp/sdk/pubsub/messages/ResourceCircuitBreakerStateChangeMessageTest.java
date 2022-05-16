package com.tracelink.dnp.sdk.pubsub.messages;

import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ResourceCircuitBreakerStateChangeMessageTest {

    @Test
    public void testConstruct() {
        String name = getClass().getSimpleName();
        CircuitBreaker.State previousState = CircuitBreaker.State.HALF_OPEN;
        CircuitBreaker.State currentState = CircuitBreaker.State.CLOSED;
        CircuitBreaker.State culminationState = CircuitBreaker.State.OPEN;

        ResourceCircuitBreakerStateChangeMessage message =
                new ResourceCircuitBreakerStateChangeMessage(name, previousState, currentState, culminationState);

        assertThat(message.getCircuitBreakerName(), is(name));
        assertThat(message.getPreviousState(), is(previousState));
        assertThat(message.getCurrentState(), is(currentState));
        assertThat(message.getCulminationState(), is(culminationState));
    }

    @Test
    public void testFromJson() {
        String name = getClass().getSimpleName();
        CircuitBreaker.State previousState = CircuitBreaker.State.HALF_OPEN;
        CircuitBreaker.State currentState = CircuitBreaker.State.CLOSED;
        CircuitBreaker.State culminationState = CircuitBreaker.State.OPEN;

        JsonObject data = new JsonObject();
        data.put(CircuitBreakerStateChangeMessage.NAME_KEY, name);
        data.put(CircuitBreakerStateChangeMessage.PREVIOUS_STATE_KEY, previousState.name());
        data.put(CircuitBreakerStateChangeMessage.CURRENT_STATE_KEY, currentState.name());
        data.put(ResourceCircuitBreakerStateChangeMessage.CULMINATION_STATE_KEY, culminationState.name());

        ResourceCircuitBreakerStateChangeMessage message = ResourceCircuitBreakerStateChangeMessage.fromData(data);
        assertThat(message.getCircuitBreakerName(), is(name));
        assertThat(message.getPreviousState(), is(previousState));
        assertThat(message.getCurrentState(), is(currentState));
        assertThat(message.getCulminationState(), is(culminationState));
    }
}
