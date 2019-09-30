package com.tracelink.dnp.sdk.models;


import com.tracelink.dnp.api.TLObject;

public class HelloRequest implements TLObject {

    private String message;

    public HelloRequest() {
    }

    public HelloRequest(String message) {
        this.message = message;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}
