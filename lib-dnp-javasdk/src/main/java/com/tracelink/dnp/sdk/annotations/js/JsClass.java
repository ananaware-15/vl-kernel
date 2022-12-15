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
     * This class extends another.
     *
     * @return Extended class; <code>Void.class</code> if not used
     */
    Class<?> extend() default Void.class;

    /**
     * Description of the class.
     *
     * @return Description
     */
    String description() default "";

    /**
     * True if the class utilizes generics; false otherwise.
     *
     * @return Whether the class utilizes generics.
     */
    boolean isGeneric() default false;
}
