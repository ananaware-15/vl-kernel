package com.tracelink.dnp.sdk.pubsub;

public class SdkTopics {

    /**
     * Contents of a source file have changed (JavaScript hot reload)
     */
    public static final String FILE_CONTENTS_CHANGE = "FILE_CONTENTS_CHANGE";

    /**
     * The cache for a source file has been invalidated
     */
    public static final String FILE_CACHED_INVALIDATED = "FILE_CACHED_INVALIDATED";

    /**
     * JavaScript hot reload configuration has changed
     */
    public static final String HOT_RELOAD_CONFIG_CHANGE = "HOT_RELOAD_CONFIG_CHANGE";

    /**
     * Remote JavaScript debugging configuration has changed
     */
    public static final String REMOTE_DEBUG_CONFIG_CHANGE = "REMOTE_DEBUG_CONFIG_CHANGE";

    /**
     * Context pool configuration has changed
     */
    public static final String CONTEXT_POOL_CREATED = "CONTEXT_POOL_CREATED";

    /**
     * Circuit breaker transition event
     */
    public static final String CIRCUIT_BREAKER_TRANSITION_EVENT = "CIRCUIT_BREAKER_TRANSITION_EVENT";
}
