package com.tracelink.sdk.annotation;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Identify event handlers.
 */
@Retention(RetentionPolicy.RUNTIME)
@Target(ElementType.TYPE)
public @interface TLHandler {

    public String application();

    public String eventName();

    public String eventVersion();

    public String[] outputs();

    public String[] publish();
}

