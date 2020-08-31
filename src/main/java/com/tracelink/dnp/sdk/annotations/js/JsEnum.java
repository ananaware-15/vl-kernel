package com.tracelink.dnp.sdk.annotations.js;

import java.lang.annotation.ElementType;
import java.lang.annotation.Target;

/**
 * Mark the enum as used by JavaScript so that it is included in the types definition file.
 */
@Target(ElementType.TYPE)
public @interface JsEnum {

    /**
     * Name of the enum as displayed in the file.  If empty the class SimpleName is used.
     *
     * @return Display name
     */
    String displayName() default "";

    /**
     * Description of the enum.
     *
     * @return Description
     */
    String description() default "";

    /**
     * List of enum values.
     *
     * @return Values
     */
    JsEnumValue[] values();
}
