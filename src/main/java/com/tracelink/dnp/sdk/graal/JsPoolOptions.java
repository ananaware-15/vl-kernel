package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

import java.util.Map;

@SuppressWarnings("unused")
public class JsPoolOptions {

    private int minIdle = 0;
    private int maxIdle = 0;
    private int maxTotal = 200;
    private long timeBetweenEvictionRunsMillis = -1; //2L * 60L * 1000L;      // 2 minutes
    private long softMinEvictableIdleTimeMillis = -1; //20L * 60L * 1000L;    // 20 minutes
    private int numTestsPerEvictionRun = 2;

    /**
     * Create JsPoolOptions from Map.
     *
     * @param options - JS pool options map
     * @return JsPoolOptions
     */
    public static JsPoolOptions fromMap(Map<?, ?> options) {
        return Json.encode(options)
                .flatMap(json -> Json.decodeValue(json, JsPoolOptions.class))
                .getOrElseGet(ex -> new JsPoolOptions());
    }

    public int getMinIdle() {
        return minIdle;
    }

    public void setMinIdle(int minIdle) {
        this.minIdle = minIdle;
    }

    public JsPoolOptions withMinIdle(int minIdle) {
        this.minIdle = minIdle;
        return this;
    }

    public int getMaxIdle() {
        return maxIdle;
    }

    public void setMaxIdle(int maxIdle) {
        this.maxIdle = maxIdle;
    }

    public JsPoolOptions withMaxIdle(int maxIdle) {
        this.maxIdle = maxIdle;
        return this;
    }

    public int getMaxTotal() {
        return maxTotal;
    }

    public void setMaxTotal(int maxTotal) {
        this.maxTotal = maxTotal;
    }

    public JsPoolOptions withMaxTotal(int maxTotal) {
        this.maxTotal = maxTotal;
        return this;
    }

    public long getTimeBetweenEvictionRunsMillis() {
        return timeBetweenEvictionRunsMillis;
    }

    public void setTimeBetweenEvictionRunsMillis(long timeBetweenEvictionRunsMillis) {
        this.timeBetweenEvictionRunsMillis = timeBetweenEvictionRunsMillis;
    }

    public JsPoolOptions withTimeBetweenEvictionRunsMillis(long timeBetweenEvictionRunsMillis) {
        this.timeBetweenEvictionRunsMillis = timeBetweenEvictionRunsMillis;
        return this;
    }

    public long getSoftMinEvictableIdleTimeMillis() {
        return softMinEvictableIdleTimeMillis;
    }

    public void setSoftMinEvictableIdleTimeMillis(long softMinEvictableIdleTimeMillis) {
        this.softMinEvictableIdleTimeMillis = softMinEvictableIdleTimeMillis;
    }

    public JsPoolOptions withSoftMinEvictableIdleTimeMillis(long softMinEvictableIdleTimeMillis) {
        this.softMinEvictableIdleTimeMillis = softMinEvictableIdleTimeMillis;
        return this;
    }

    public int getNumTestsPerEvictionRun() {
        return numTestsPerEvictionRun;
    }

    public void setNumTestsPerEvictionRun(int numTestsPerEvictionRun) {
        this.numTestsPerEvictionRun = numTestsPerEvictionRun;
    }

    public JsPoolOptions withNumTestsPerEvictionRun(int numTestsPerEvictionRun) {
        this.numTestsPerEvictionRun = numTestsPerEvictionRun;
        return this;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof JsPoolOptions)) {
            return false;
        }

        JsPoolOptions that = (JsPoolOptions) other;

        return new EqualsBuilder()
                .append(minIdle, that.minIdle)
                .append(maxIdle, that.maxIdle)
                .append(maxTotal, that.maxTotal)
                .append(timeBetweenEvictionRunsMillis, that.timeBetweenEvictionRunsMillis)
                .append(softMinEvictableIdleTimeMillis, that.softMinEvictableIdleTimeMillis)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(minIdle)
                .append(maxIdle)
                .append(maxTotal)
                .append(timeBetweenEvictionRunsMillis)
                .append(softMinEvictableIdleTimeMillis)
                .toHashCode();
    }
}
