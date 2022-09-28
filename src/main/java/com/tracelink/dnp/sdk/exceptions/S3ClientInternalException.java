package com.tracelink.dnp.sdk.exceptions;

/**
 * This is an exception class, needs to be thrown in cases when fall-back needs to be performed
 * while processing the s3 request.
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