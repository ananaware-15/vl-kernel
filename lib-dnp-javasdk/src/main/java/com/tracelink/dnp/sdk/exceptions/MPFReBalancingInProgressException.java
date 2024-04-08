package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.api.exceptions.MPFException;

import java.util.Map;

public class MPFReBalancingInProgressException extends MPFException {
    public MPFReBalancingInProgressException(String errMessage) {
        super(errMessage);
    }
}
