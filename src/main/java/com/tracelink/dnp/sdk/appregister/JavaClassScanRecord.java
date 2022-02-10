package com.tracelink.dnp.sdk.appregister;

import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class JavaClassScanRecord implements ScanRecord {

    private final Class<?> annotatedClass;

    public JavaClassScanRecord(Class<?> annotatedClass) {
        this.annotatedClass = annotatedClass;
    }

    public Class<?> getAnnotatedClass() {
        return annotatedClass;
    }

    @Override
    public String toString() {
        return annotatedClass.getName();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof JavaClassScanRecord)) {
            return false;
        }

        JavaClassScanRecord that = (JavaClassScanRecord) other;
        return new EqualsBuilder()
                .append(annotatedClass, that.annotatedClass)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(annotatedClass)
                .toHashCode();
    }
}
