package com.tracelink.dnp.sdk.exceptions;

public class ElasticsearchInitializationException extends RuntimeException {
    public ElasticsearchInitializationException(String message) {
        super(message);
    }

    public ElasticsearchInitializationException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
