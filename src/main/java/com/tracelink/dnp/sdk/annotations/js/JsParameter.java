package com.tracelink.dnp.sdk.annotations.js;

/**
 * Used in function declarations to define input types.
 */
public @interface JsParameter {

    /**
     * Parameter type.  Can be Boolean, Number, String, GenericTLObject, or a user-defined type.
     *
     * @return Parameter type
     */
    Class<?> type();

    /**
     * True if the parameter is an array of the above types; false otherwise.
     *
     * @return True if the parameter type is an array
     */
    boolean isArray() default false;

    /**
     * Parameter name.
     *
     * @return Name
     */
    String name();

    /**
     * Parameter description.
     *
     * @return Description
     */
    String description() default "";
}
