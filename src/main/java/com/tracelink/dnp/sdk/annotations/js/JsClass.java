package com.tracelink.dnp.sdk.annotations.js;

import java.lang.annotation.ElementType;
import java.lang.annotation.Target;

/**
 * Mark the class as used by JavaScript so that it is included in the types definition file.
 */
@Target(ElementType.TYPE)
public @interface JsClass {

    /**
     * Name of the class as displayed in the file.  If empty the class SimpleName is used.
     *
     * @return Display name
     */
    String displayName() default "";

    /**
     * Description of the class.
     *
     * @return Description
     */
    String description() default "";
}
