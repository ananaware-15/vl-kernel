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
     * Remote JavaScript debugging configuration has changed
     */
    REMOTE_DEBUG_CONFIG_CHANGE,

    /**
     * Context pool configuration has changed
     */
    CONTEXT_POOL_CREATED,

    /**
     * Circuit breaker transition event
     */
    CIRCUIT_BREAKER_TRANSITION_EVENT
}
