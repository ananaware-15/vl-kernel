package com.tracelink.dnp.sdk.models.s3;


import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Map;

/**
 * Created by bsturim on 6/22/16.
 */
public class S3Configuration {
    @JsonProperty
    private Boolean failOnClassNotMapped = true;

    @JsonProperty
    private String environment = "";

    @JsonProperty
    private String serviceName = "";

    @JsonProperty
    private List<S3BucketConfiguration> configuredBuckets = Lists.newArrayList();

    @JsonProperty
    private List<S3Type2BucketMapping> s3Type2BucketMappings = Lists.newArrayList();

    @JsonIgnore
    private Map<Class<? extends S3BucketType>, List<String>> s3Type2BucketMap = Maps.newHashMap();

    public S3Configuration() {
    }

    /**
     * S3 Configuration class.
     *
     * @param failOnClassNotMapped - Should fail on cpass not mapped
     * @param configuredBuckets - List of configured buckets
     * @param s3Type2BucketMappings - Category to bucket mappings
     */
    public S3Configuration(Boolean failOnClassNotMapped,
                           List<S3BucketConfiguration> configuredBuckets,
                           List<S3Type2BucketMapping> s3Type2BucketMappings) {
        this.failOnClassNotMapped = failOnClassNotMapped;
        this.configuredBuckets = configuredBuckets;
        this.s3Type2BucketMappings = s3Type2BucketMappings;
    }

    /**
     * S3 Configuration class.
     *
     * @param failOnClassNotMapped - Should fail on cpass not mapped
     * @param configuredBuckets - List of configured buckets
     * @param s3Type2BucketMappings - Category to bucket mappings
     * @param environment - Current environment name
     * @param serviceName - Current service name
     */
    public S3Configuration(Boolean failOnClassNotMapped,
                           List<S3BucketConfiguration> configuredBuckets,
                           List<S3Type2BucketMapping> s3Type2BucketMappings,
                           String environment,
                           String serviceName) {
        this.failOnClassNotMapped = failOnClassNotMapped;
        this.configuredBuckets = configuredBuckets;
        this.s3Type2BucketMappings = s3Type2BucketMappings;
        setEnvironment(environment);
        setServiceName(serviceName);
    }

    public Boolean getFailOnClassNotMapped() {
        return failOnClassNotMapped;
    }

    public void setFailOnClassNotMapped(Boolean failOnClassNotMapped) {
        this.failOnClassNotMapped = failOnClassNotMapped;
    }

    public List<S3BucketConfiguration> getConfiguredBuckets() {
        return configuredBuckets;
    }

    public void setConfiguredBuckets(List<S3BucketConfiguration> configuredBuckets) {
        this.configuredBuckets = configuredBuckets;
    }

    public List<S3Type2BucketMapping> getS3Type2BucketMappings() {
        return s3Type2BucketMappings;
    }

    public void setS3Type2BucketMappings(List<S3Type2BucketMapping> s3Type2BucketMappings) {
        this.s3Type2BucketMappings = s3Type2BucketMappings;
    }

    public Map<Class<? extends S3BucketType>, List<String>> getS3Type2BucketMap() {
        return s3Type2BucketMap;
    }

    public void setS3Type2BucketMap(Map<Class<? extends S3BucketType>, List<String>> s3Category2BucketMap) {
        this.s3Type2BucketMap = s3Category2BucketMap;
    }

    public String getEnvironment() {
        return environment;
    }

    public void setEnvironment(String environment) {
        this.environment = StringUtils.trimToEmpty(environment);
    }

    public String getServiceName() {
        return serviceName;
    }

    public void setServiceName(String serviceName) {
        this.serviceName = StringUtils.trimToEmpty(serviceName);
    }
}
