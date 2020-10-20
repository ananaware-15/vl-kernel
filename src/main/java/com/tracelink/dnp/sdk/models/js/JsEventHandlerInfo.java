package com.tracelink.dnp.sdk.models.js;

import com.google.common.collect.Lists;

import java.util.List;

public class JsEventHandlerInfo {
    private String input;
    private String output;
    private String handler;
    private List<String> uses = Lists.newArrayList();
    private List<String> policies = Lists.newArrayList();

    JsEventHandlerInfo() {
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

    public String getHandler() {
        return handler;
    }

    public void setHandler(String handler) {
        this.handler = handler;
    }

    public List<String> getUses() {
        return uses;
    }

    public void setUses(List<String> uses) {
        this.uses = uses;
    }

    public List<String> getPolicies() {
        return policies;
    }

    public void setPolicies(List<String> policies) {
        this.policies = policies;
    }
}
