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
    private Boolean enableAccessControl = true;

    @JsonProperty
    private String environment = "";

    @JsonProperty
    private String serviceName = "";

    @JsonProperty
    private List<S3BucketConfiguration> configuredBuckets = Lists.newArrayList();

    @JsonProperty
    private List<S3Category2BucketMapping> s3Category2BucketMappings = Lists.newArrayList();

    @JsonIgnore
    private Map<Class<? extends IS3Category>, List<String>> s3Category2BucketMap = Maps.newHashMap();

    public S3Configuration() {
    }

    /**
     * S3 Configuration class.
     *
     * @param failOnClassNotMapped      - Should fail on cpass not mapped
     * @param configuredBuckets         - List of configured buckets
     * @param s3Category2BucketMappings - Category to bucket mappings
     */
    public S3Configuration(Boolean failOnClassNotMapped,
                           List<S3BucketConfiguration> configuredBuckets,
                           List<S3Category2BucketMapping> s3Category2BucketMappings) {
        this.failOnClassNotMapped = failOnClassNotMapped;
        this.configuredBuckets = configuredBuckets;
        this.s3Category2BucketMappings = s3Category2BucketMappings;
    }

    /**
     * S3 Configuration class.
     *
     * @param failOnClassNotMapped      - Should fail on cpass not mapped
     * @param configuredBuckets         - List of configured buckets
     * @param s3Category2BucketMappings - Category to bucket mappings
     * @param environment               - Current environment name
     * @param serviceName               - Current service name
     */
    public S3Configuration(Boolean failOnClassNotMapped,
                           List<S3BucketConfiguration> configuredBuckets,
                           List<S3Category2BucketMapping> s3Category2BucketMappings,
                           String environment,
                           String serviceName) {
        this.failOnClassNotMapped = failOnClassNotMapped;
        this.configuredBuckets = configuredBuckets;
        this.s3Category2BucketMappings = s3Category2BucketMappings;
        setEnvironment(environment);
        setServiceName(serviceName);
    }

    public Boolean getFailOnClassNotMapped() {
        return failOnClassNotMapped;
    }

    public void setFailOnClassNotMapped(Boolean failOnClassNotMapped) {
        this.failOnClassNotMapped = failOnClassNotMapped;
    }

    public Boolean getEnableAccessControl() {
        return enableAccessControl;
    }

    public void setEnableAccessControl(Boolean enableAccessControl) {
        this.enableAccessControl = enableAccessControl;
    }

    public List<S3BucketConfiguration> getConfiguredBuckets() {
        return configuredBuckets;
    }

    public void setConfiguredBuckets(List<S3BucketConfiguration> configuredBuckets) {
        this.configuredBuckets = configuredBuckets;
    }

    public List<S3Category2BucketMapping> getS3Category2BucketMappings() {
        return s3Category2BucketMappings;
    }

    public void setS3Category2BucketMappings(List<S3Category2BucketMapping> s3Category2BucketMappings) {
        this.s3Category2BucketMappings = s3Category2BucketMappings;
    }

    public Map<Class<? extends IS3Category>, List<String>> getS3Category2BucketMap() {
        return s3Category2BucketMap;
    }

    public void setS3Category2BucketMap(Map<Class<? extends IS3Category>, List<String>> s3Category2BucketMap) {
        this.s3Category2BucketMap = s3Category2BucketMap;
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
