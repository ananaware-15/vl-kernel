package com.tracelink.tde.sdk.models;

import com.tracelink.tde.api.TLObject;

public class HelloResponse implements TLObject {

    private String message;

    public HelloResponse() {
    }

    public HelloResponse(String message) {
        this.message = message;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}
