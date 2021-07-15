package com.tracelink.dnp.sdk.annotations.js;

/**
 * Used in function declarations to define output type.
 */
public @interface JsReturnType {

    /**
     * Return type.  Can be Boolean, Number, String, GenericTLObject, or a user-defined type.
     *
     * @return Class type
     */
    Class<?> type();

    /**
     * Set if the return type is a collection type and requires a generic type.
     * Example:
     * <code>
     * function applicationMemberships(): TLCollection{@literal <}ApplicationMembership{@literal >}
     * </code>
     *
     * @return Generic type; used if not <code>Void.class</code>
     */
    Class<?> genericType() default Void.class;

    /**
     * True if the return type is an array of the above types; false otherwise.
     *
     * @return True if the return type is an array
     */
    boolean isArray() default false;

    /**
     * Return description.
     *
     * @return Description
     */
    String description() default "";
}
