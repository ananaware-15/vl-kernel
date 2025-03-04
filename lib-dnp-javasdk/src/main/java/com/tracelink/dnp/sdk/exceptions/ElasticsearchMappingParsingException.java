package com.tracelink.dnp.sdk.exceptions;

/**
 * Exception thrown when there is an error while parsing Elasticsearch mappings.
 * This is a runtime exception used to indicate issues in mapping structure or processing.
 */
public class ElasticsearchMappingParsingException extends RuntimeException {

    /**
     * Constructs a new exception with the specified detail message.
     *
     * @param message the detail message explaining the reason for the exception
     */
    public ElasticsearchMappingParsingException(String message) {
        super(message);
    }

    /**
     * Constructs a new exception with the specified detail message and cause.
     *
     * @param message   the detail message explaining the reason for the exception
     * @param throwable the cause of the exception (can be another exception that led to this error)
     */
    public ElasticsearchMappingParsingException(String message, Throwable throwable) {
        super(message, throwable);
    }
}
