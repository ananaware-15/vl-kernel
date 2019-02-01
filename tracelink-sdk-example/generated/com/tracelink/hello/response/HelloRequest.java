package com.tracelink.hello.response;


import com.tracelink.sdk.TLObject;

public class HelloRequest implements TLObject {

    private String message;

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }
}
