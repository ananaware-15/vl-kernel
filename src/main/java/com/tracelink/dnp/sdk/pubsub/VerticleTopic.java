package com.tracelink.dnp.sdk.pubsub;

public enum VerticleTopic {

    /**
     * Application configuration has changed
     */
    APP_CONFIG_CHANGE,

    /**
     * Contents of a source file have changed (JavaScript hot reload)
     */
    FILE_CONTENTS_CHANGE,

    /**
     * Hot reload feature has been toggled on or off
     */
    HOT_RELOAD_TOGGLE,

    /**
     * Remote JavaScript debugging feature has been toggled on or off
     */
    REMOTE_DEBUG_TOGGLE,

    /**
     * Circuit breaker transition event
     */
    CIRCUIT_BREAKER_TRANSITION_EVENT
}
