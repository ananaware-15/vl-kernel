package com.tracelink.dnp.sdk.annotations.js;

import java.lang.annotation.ElementType;
import java.lang.annotation.Target;

/**
 * Used in class declarations to define a value that is accessed as an object property.
 */
@Target({ElementType.METHOD, ElementType.FIELD})
public @interface JsProperty {

    /**
     * Property type.  Can be Boolean, Number, String, GenericTLObject, or a user-defined type.
     *
     * @return Property type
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
     * True if the property is an array of the above types; false otherwise.
     *
     * @return True if the property type is an array
     */
    boolean isArray() default false;

    /**
     * Property name.
     *
     * @return Name
     */
    String name();

    /**
     * Property description.
     *
     * @return Description
     */
    String description() default "";
}
