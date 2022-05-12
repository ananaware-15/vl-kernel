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
     * Handler circuit breaker state change event
     */
    HANDLER_CIRCUIT_BREAKER_EVENT,

    /**
     * Resource circuit breaker state change event
     */
    RESOURCE_CIRCUIT_BREAKER_EVENT
}
