package com.tracelink.dnp.sdk.exceptions;

/**
 * This is an exception class, needs to be thrown in cases when s3 fallback needs to be triggered
 */
public class S3ClientInternalException extends RuntimeException {

    /**
     * To construct S3ClientInternalException with error message
     *
     * @param message : error message
     */
    public S3ClientInternalException(String message) {
        super(message);
    }

}