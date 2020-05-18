package com.tracelink.dnp.kernel;

import com.tracelink.dnp.api.TLObject;

public class TLObjectMessage implements TLObject {

    private String message;

    public void setMessage(String message) {
        this.message = message;
    }

    public String getMessage() {
        return message;
    }
}
