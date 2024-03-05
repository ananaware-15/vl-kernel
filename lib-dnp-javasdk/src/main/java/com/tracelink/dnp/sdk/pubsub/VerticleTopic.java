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
     * The cache for a source file has been invalidated
     */
    FILE_CACHED_INVALIDATED,

    /**
     * JavaScript hot reload configuration has changed
     */
    HOT_RELOAD_CONFIG_CHANGE,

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
