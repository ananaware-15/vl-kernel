package com.tracelink.dnp.sdk.models;

import com.tracelink.dnp.api.TLObject;

import java.util.Arrays;
import java.util.List;

public class HelloResponse implements TLObject {

    private String message;
    private List<Hello> hello = Arrays.asList(new Hello(), new Hello(), new Hello());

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

    public List<Hello> getHello() {
        return hello;
    }

    public void setHello(List<Hello> hello) {
        this.hello = hello;
    }
}
