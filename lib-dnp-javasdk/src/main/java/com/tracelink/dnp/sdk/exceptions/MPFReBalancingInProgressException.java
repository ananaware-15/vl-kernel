/*
 * Copyright (C) 2024. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.MPFException;

/**
 * Exception thrown when a message is being commited while consumer re-balancing is in progress
 *
 * Created on 09APR2024
 */
public class MPFReBalancingInProgressException extends MPFException {
    public MPFReBalancingInProgressException(String errMessage) {
        super(errMessage);
    }
}
