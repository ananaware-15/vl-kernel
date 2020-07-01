package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.DnpException;

public class InvalidAwsClientException extends DnpException {
    public InvalidAwsClientException(String message) {
        super(message);
    }

    public InvalidAwsClientException(String message, Throwable cause) {
        super(message, cause);
    }
}
