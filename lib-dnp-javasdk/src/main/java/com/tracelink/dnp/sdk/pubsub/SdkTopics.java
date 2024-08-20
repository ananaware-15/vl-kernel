package com.tracelink.dnp.sdk.pubsub;

import com.tracelink.dnp.common.pubsub.VerticleMessengerTopic;

public class SdkTopics {

    /**
     * Hot reload configuration has changed
     */
    @VerticleMessengerTopic
    public static final String HOT_RELOAD_CONFIG_CHANGE = "HOT_RELOAD_CONFIG_CHANGE";

    /**
     * Circuit breaker transition event
     */
    @VerticleMessengerTopic
    public static final String CIRCUIT_BREAKER_TRANSITION_EVENT = "CIRCUIT_BREAKER_TRANSITION_EVENT";
}
