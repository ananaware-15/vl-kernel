package com.tracelink.dnp.sdk.annotations.testCases.schema;

import com.tracelink.dnp.api.TLObject;

public class HelloSchema implements TLObject {

    private String message;

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public HelloSchema withMessage(String message) {
        this.message = message;
        return this;
    }
}
