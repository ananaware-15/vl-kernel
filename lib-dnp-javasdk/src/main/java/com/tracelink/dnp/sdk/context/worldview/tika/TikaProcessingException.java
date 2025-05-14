package com.tracelink.dnp.sdk.context.worldview.tika;

/**
 * Custom exception for errors during Tika content processing.
 */
public class TikaProcessingException extends Exception {

    /**
     * Creates a new exception with a message and cause.
     *
     * @param message the error message
     * @param cause   the original cause of the error
     */
    public TikaProcessingException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * Creates a new exception with a message.
     *
     * @param message the error message
     */
    public TikaProcessingException(String message) {
        super(message);
    }
}
