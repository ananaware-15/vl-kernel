package com.tracelink.sdk.annotation;

public @interface TLModule {

    /**
     * The application short name
     * @return
     */
    String application();

    /**
     * The application version
     * @return
     */
    String version();
}
