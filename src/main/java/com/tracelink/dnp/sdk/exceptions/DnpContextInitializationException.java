package com.tracelink.dnp.sdk.exceptions;

import com.tracelink.dnp.sdk.context.DnpContextBuilder;

public class DnpContextInitializationException extends RuntimeException {

    public DnpContextInitializationException(DnpContextBuilder.BuilderType builderType, Throwable cause) {
        super(genMessage(builderType), cause);
    }

    private static String genMessage(DnpContextBuilder.BuilderType builderType) {
        return "Failed to initialize DnpContext"
                + (builderType == DnpContextBuilder.BuilderType.RX ? "Rx" : "");
    }
}
