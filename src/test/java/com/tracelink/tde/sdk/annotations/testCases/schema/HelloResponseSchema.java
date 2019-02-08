package com.tracelink.tde.sdk.annotations.testCases.schema;

import com.tracelink.tde.api.TLObject;

public class HelloResponseSchema implements TLObject {

    private String message;

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}
