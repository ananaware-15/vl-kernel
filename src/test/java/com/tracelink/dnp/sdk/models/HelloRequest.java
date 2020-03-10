package com.tracelink.dnp.sdk.models;


import com.tracelink.dnp.api.TLObject;

import java.util.Random;

public class HelloRequest implements TLObject {

    private String message;
    private int index = new Random().nextInt(100);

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

    public int getIndex() {
        return index;
    }

    public void setIndex(int index) {
        this.index = index;
    }
}
