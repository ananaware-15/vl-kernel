package com.tracelink.dnp.sdk.context;

public class ModuleHealthCheckConfig {
    private long milliSecondFrequency = 60000L;

    private int maxFailures = 3;

    private long timeout = 60000L;

    public long getMilliSecondFrequency() {
        return this.milliSecondFrequency;
    }

    public void setMilliSecondFrequency(long milliSecondFrequency) {
        this.milliSecondFrequency = milliSecondFrequency;
    }

    public int getMaxFailures() {
        return this.maxFailures;
    }

    public void setMaxFailures(int maxFailures) {
        this.maxFailures = maxFailures;
    }

    public long getTimeout() {
        return this.timeout;
    }

    public void setTimeout(long timeout) {
        this.timeout = timeout;
    }
}
