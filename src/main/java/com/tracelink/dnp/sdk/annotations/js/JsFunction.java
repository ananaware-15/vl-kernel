package com.tracelink.dnp.sdk.annotations.js;

import java.lang.annotation.ElementType;
import java.lang.annotation.Target;

/**
 * Mark the function as used by JavaScript so that it is included in the types definition file.
 */
@Target(ElementType.METHOD)
public @interface JsFunction {

    /**
     * Detailed function description.
     *
     * @return Description
     */
    String description() default "";

    /**
     * List of function input parameters.
     *
     * @return Input parameters
     */
    JsParameter[] parameters();

    /**
     * Function return type.  Set to {@code null} to indicate a void method (no return value).
     *
     * @return Return type
     */
    JsReturnType returnType();

}
