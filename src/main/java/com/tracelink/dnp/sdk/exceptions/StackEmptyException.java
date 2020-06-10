/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

/**
 * Exception thrown when an operation is called on an empty stack.
 * Created on 6/9/20
 * @author Alex Stucki
 */
public class StackEmptyException extends RuntimeException {

    /**
     * Construct StackEmptyException for when stack is empty and the developer attempts to perform an action on it.
     *
     * @param message Detailed exception message
     */
    public StackEmptyException(String message) {
        super(message);
    }
}
