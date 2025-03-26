package com.tracelink.dnp.sdk.context.worldview.tika;

public class TikaProcessingException extends Exception {

    public TikaProcessingException(String message, Throwable cause) {
        super(message, cause);
    }

    public TikaProcessingException(String message) {
        super(message);
    }
}
