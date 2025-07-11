package com.tracelink.dnp.sdk.context.worldview.utils;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.sdk.models.elasticsearch.ElasticsearchConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import software.amazon.awssdk.regions.Region;

import java.util.Locale;

import static org.apache.commons.lang3.StringUtils.isEmpty;

public class AwsConfigSchema {

    @JsonProperty
    private String accessKey = null;

    @JsonProperty
    private String secretAccessKey = null;

    @JsonProperty
    private Region region = null;

    @JsonProperty
    private S3Configuration s3Configuration = null;

    @JsonProperty
    private ElasticsearchConfiguration elasticsearchConfiguration = null;

    @JsonProperty
    private Integer maxErrorRetry = null;

    @JsonProperty
    private Integer connectionTimeout = null;

    @JsonProperty
    private Integer socketTimeout = null;

    @JsonProperty
    private Integer baseDelay = null;

    @JsonProperty
    private Integer throttledBaseDelay = null;

    @JsonProperty
    private Integer maxBackoff = null;

    public AwsConfigSchema() {
    }

    public String getAccessKey() {
        return accessKey;
    }

    public void setAccessKey(String accessKey) {
        this.accessKey = accessKey;
    }

    public String getSecretAccessKey() {
        return secretAccessKey;
    }

    public void setSecretAccessKey(String secretAccessKey) {
        this.secretAccessKey = secretAccessKey;
    }

    public String getRegion() {
        return region.id();
    }

    public void setRegion(String region) {
        this.region = Region.of(region);
    }

    public S3Configuration getS3Configuration() {
        return s3Configuration;
    }

    public void setS3Configuration(S3Configuration s3Configuration) {
        this.s3Configuration = s3Configuration;
    }

    public void setElasticsearchConfiguration(ElasticsearchConfiguration elasticsearchConfiguration) {
        this.elasticsearchConfiguration = elasticsearchConfiguration;
    }

    public ElasticsearchConfiguration getElasticsearchConfiguration() {
        return elasticsearchConfiguration;
    }

    public Integer getMaxErrorRetry() {
        return maxErrorRetry;
    }

    public void setMaxErrorRetry(Integer maxErrorRetry) {
        this.maxErrorRetry = maxErrorRetry;
    }

    public Integer getConnectionTimeout() {
        return connectionTimeout;
    }

    public void setConnectionTimeout(Integer connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
    }

    public Integer getSocketTimeout() {
        return socketTimeout;
    }

    public void setSocketTimeout(Integer socketTimeout) {
        this.socketTimeout = socketTimeout;
    }

    public Integer getBaseDelay() {
        return baseDelay;
    }

    public void setBaseDelay(Integer baseDelay) {
        this.baseDelay = baseDelay;
    }

    public Integer getThrottledBaseDelay() {
        return throttledBaseDelay;
    }

    public void setThrottledBaseDelay(Integer throttledBaseDelay) {
        this.throttledBaseDelay = throttledBaseDelay;
    }

    public Integer getMaxBackoff() {
        return maxBackoff;
    }

    public void setMaxBackoff(Integer maxBackoff) {
        this.maxBackoff = maxBackoff;
    }

    /**
     * Validate config settings.
     * @param config - Configuration to validate.
     * @throws RuntimeException - Throw exception on failure
     */
    public static void validateAwsConfig(AwsConfigSchema config) throws RuntimeException {

        if (!isEmpty(config.getAccessKey()) && config.getAccessKey()
                .toLowerCase(Locale.ENGLISH).contains("change_me")) {
            throw new RuntimeException("Failed to validate configuration settings for 'awsAccessKey'");
        }

        if (!isEmpty(config.getSecretAccessKey()) && config.getSecretAccessKey()
                .toLowerCase(Locale.ENGLISH).contains("change_me")) {
            throw new RuntimeException("Failed to validate configuration settings for 'awsSecretAccessKey'");
        }

        if (config.getS3Configuration() == null) {
            throw new RuntimeException("Failed to validate configuration settings for 's3Configuration'");
        }

        try {
            Region.of(config.getRegion());
        } catch (IllegalArgumentException ex) {
            throw new RuntimeException("Failed to validate configuration settings for 'awsRegion'");
        }
    }
}
