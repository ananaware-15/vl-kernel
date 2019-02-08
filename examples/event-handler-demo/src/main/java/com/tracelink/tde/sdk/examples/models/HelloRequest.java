package com.tracelink.tde.sdk.examples.models;


import com.tracelink.tde.api.TLObject;

public class HelloRequest implements TLObject {

    private String message;

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}
