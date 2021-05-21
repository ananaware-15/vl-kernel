package com.tracelink.dnp.sdk.appregister;

public class JavaClassScanRecord implements ScanRecord {

    private final Class<?> annotatedClass;

    JavaClassScanRecord(Class<?> annotatedClass) {
        this.annotatedClass = annotatedClass;
    }

    public Class<?> getAnnotatedClass() {
        return annotatedClass;
    }

    @Override
    public String toString() {
        return annotatedClass.getName();
    }
}
