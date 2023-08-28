/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

/**
 * Exception thrown when a message is too large for the current memory allocation
 *
 * Created on 28AUG2023
 */
public class MPFMessageTooLargeException extends RuntimeException {

    /**
     * Constructor
     *
     * @param message Error Message
     */
    public MPFMessageTooLargeException (String message) {
        super(message);
    }
}
