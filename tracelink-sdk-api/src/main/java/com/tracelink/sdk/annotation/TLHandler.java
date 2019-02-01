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

    /**
     * The event application short name
     * @return
     */
    public String application() default "";

    /**
     * The event name
     * @return
     */
    public String eventName();

    /**
     * The event version
     * @return
     */
    public String eventVersion();

    /**
     * Option output event schemas
     * @return
     */
    public String[] outputs() default {};

    /**
     * Option event schemas for publishing events
     * @return
     */
    public String[] publish() default {};
}

