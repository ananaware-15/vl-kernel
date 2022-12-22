package com.tracelink.dnp.sdk.annotations.js;

/**
 * Used in enum declarations to define enum properties.
 */
public @interface JsEnumValue {

    /**
     * Enum constant (name).
     *
     * @return Name
     */
    String name();

    /**
     * Enum value.
     *
     * @return Value
     */
    String value();
}
