package com.tracelink.dnp.sdk.models;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.messages.v2.payload.MPFMessage;

import java.util.Map;

public class TestMpfMessageV2 implements TLObject {
    private String name;

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public TestMpfMessageV2 withName(String name) {
        this.name = name;
        return this;
    }
}
