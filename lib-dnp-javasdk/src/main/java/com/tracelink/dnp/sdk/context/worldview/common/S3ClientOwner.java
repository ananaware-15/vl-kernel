package com.tracelink.dnp.sdk.context.worldview.common;

public enum S3ClientOwner {
    TRACELINK_TWF("tracelink_twf");

    private final String value;

    private S3ClientOwner(String value) {
        this.value = value;
    }

    @Override
    public String toString() {
        return value;
    }
}