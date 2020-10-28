package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;

import java.util.List;

public class ProxyEvent {
    private String input;
    private String output;
    private List<String> policies = Lists.newArrayList();

    ProxyEvent() {
    }

    public String getInput() {
        return input;
    }

    public void setInput(String input) {
        this.input = input;
    }

    public String getOutput() {
        return output;
    }

    public void setOutput(String output) {
        this.output = output;
    }

    public List<String> getPolicies() {
        return policies;
    }

    public void setPolicies(List<String> policies) {
        this.policies = policies;
    }
}
