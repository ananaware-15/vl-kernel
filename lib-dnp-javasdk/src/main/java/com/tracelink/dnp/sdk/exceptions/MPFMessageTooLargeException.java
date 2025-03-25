/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.NonRetryableException;

/**
 * Exception thrown when a message is too large for the current memory allocation
 *
 * Created on 28AUG2023
 */
public class MPFMessageTooLargeException extends NonRetryableException {

    /**
     * Constructor
     *
     * @param message Error Message
     */
    public MPFMessageTooLargeException(String message) {
        super(message);
    }
}
