package com.tracelink.dnp.sdk.models;


import com.google.common.collect.Lists;
import com.tracelink.dnp.api.TLObject;

import java.util.List;

public class HelloRequest implements TLObject {

    private String message;
    private int value;
    private List<Hello> hello = Lists.newArrayList(new Hello(), new Hello(), new Hello());

    public HelloRequest() {
    }

    public HelloRequest(String message) {
        this.message = message;
    }

    public HelloRequest(String message, int value) {
        this.message = message;
        this.value = value;
    }

    public String getMessage() {
        return message;
    }

    public void setMessage(String message) {
        this.message = message;
    }

    public int getValue() {
        return value;
    }

    public void setValue(int value) {
        this.value = value;
    }

    public List<Hello> getHello() {
        return hello;
    }

    public void setHello(List<Hello> hello) {
        this.hello = hello;
    }
}
