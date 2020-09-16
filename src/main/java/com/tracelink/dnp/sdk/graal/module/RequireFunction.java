package com.tracelink.dnp.sdk.graal.module;

import com.tracelink.dnp.api.exceptions.InternalServerErrorException;

@FunctionalInterface
public interface RequireFunction {
    public Object require(String module) throws InternalServerErrorException;
}
