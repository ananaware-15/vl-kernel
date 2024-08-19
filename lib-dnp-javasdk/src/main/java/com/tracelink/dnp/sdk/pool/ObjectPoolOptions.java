package com.tracelink.dnp.sdk.pool;

import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;

public class ObjectPoolOptions {

    /**
     * Create ObjectPoolOptions from configuration.
     *
     * @param config - Context config map
     * @return ObjectPoolOptions
     */
    public static ObjectPoolOptions fromConfig(JsonObject config) {
        return config.mapTo(ObjectPoolOptions.class)
                .orElse(new ObjectPoolOptions());
    }

    private int minIdle = 0;
    private int maxIdle = 0;
    private int maxTotal = 500;
    private int maxWaitTimeMs = 5000;
    private long timeBetweenEvictionRunsMillis = -1;
    private long softMinEvictableIdleTimeMillis = -1;
    private int numTestsPerEvictionRun = 2;

    public int getMinIdle() {
        return minIdle;
    }

    public void setMinIdle(int minIdle) {
        this.minIdle = minIdle;
    }

    public int getMaxIdle() {
        return maxIdle;
    }

    public void setMaxIdle(int maxIdle) {
        this.maxIdle = maxIdle;
    }

    public int getMaxTotal() {
        return maxTotal;
    }

    public void setMaxTotal(int maxTotal) {
        this.maxTotal = maxTotal;
    }

    public int getMaxWaitTimeMs() {
        return maxWaitTimeMs;
    }

    public void setMaxWaitTimeMs(int maxWaitTimeMs) {
        this.maxWaitTimeMs = maxWaitTimeMs;
    }

    public long getTimeBetweenEvictionRunsMillis() {
        return timeBetweenEvictionRunsMillis;
    }

    public void setTimeBetweenEvictionRunsMillis(long timeBetweenEvictionRunsMillis) {
        this.timeBetweenEvictionRunsMillis = timeBetweenEvictionRunsMillis;
    }

    public long getSoftMinEvictableIdleTimeMillis() {
        return softMinEvictableIdleTimeMillis;
    }

    public void setSoftMinEvictableIdleTimeMillis(long softMinEvictableIdleTimeMillis) {
        this.softMinEvictableIdleTimeMillis = softMinEvictableIdleTimeMillis;
    }

    public int getNumTestsPerEvictionRun() {
        return numTestsPerEvictionRun;
    }

    public void setNumTestsPerEvictionRun(int numTestsPerEvictionRun) {
        this.numTestsPerEvictionRun = numTestsPerEvictionRun;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof ObjectPoolOptions)) {
            return false;
        }

        ObjectPoolOptions options = (ObjectPoolOptions) other;

        return new EqualsBuilder()
                .append(minIdle, options.minIdle)
                .append(maxIdle, options.maxIdle)
                .append(maxTotal, options.maxTotal)
                .append(timeBetweenEvictionRunsMillis, options.timeBetweenEvictionRunsMillis)
                .append(softMinEvictableIdleTimeMillis, options.softMinEvictableIdleTimeMillis)
                .append(numTestsPerEvictionRun, options.numTestsPerEvictionRun)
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
                .append(numTestsPerEvictionRun)
                .toHashCode();
    }
}
