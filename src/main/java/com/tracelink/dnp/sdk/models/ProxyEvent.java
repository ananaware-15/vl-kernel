package com.tracelink.dnp.sdk.models;

public class ProxyEvent {
    private String input;
    private String output;
    private String targetAppName;

    public String getInput() {
        return input;
    }

    public void setInput(String input) {
        this.input = input;
    }

    public ProxyEvent withInput(String input) {
        this.input = input;
        return this;
    }

    public String getOutput() {
        return output;
    }

    public void setOutput(String output) {
        this.output = output;
    }

    public ProxyEvent withOutput(String output) {
        this.output = output;
        return this;
    }

    public String getTargetAppName() {
        return targetAppName;
    }

    public void setTargetAppName(String targetAppName) {
        this.targetAppName = targetAppName;
    }

    public ProxyEvent withTargetAppName(String targetAppName) {
        this.targetAppName = targetAppName;
        return this;
    }
}
