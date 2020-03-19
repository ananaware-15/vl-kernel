package com.tracelink.dnp.sdk.database.worldview.model;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;

/**
 * Annotation indicates whether a field should be included in the secondary index. This is
 * similar to a SQL statement indicating that a column should be indexed.
 * <p>
 * To declare that a field should be used as a secondary index, annotate the field as shown below:
 * class MyPayload implements Payload {
 *    <code>@JsonIdx String worthIndexing;}</code>
 */
@Target(ElementType.FIELD)
@Retention(RetentionPolicy.RUNTIME)
public @interface IndexAttribute {

    /** Returns true if the field should be indexed as a secondary index */
    boolean index() default true;

    /** Returns the first release version in which this field is included in the index */
    double since() default Double.NEGATIVE_INFINITY;

    /** Returns the last release version in which this field is included in the index */
    double until() default Double.POSITIVE_INFINITY;
}
