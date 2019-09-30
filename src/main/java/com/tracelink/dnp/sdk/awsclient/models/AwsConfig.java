package com.tracelink.dnp.sdk.awsclient.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.regions.Region;

import java.util.Locale;

import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * Created by cdriscoll on 4/7/17.
 */
public class AwsConfig {

    private static final Logger LOGGER = LoggerFactory.getLogger(AwsConfig.class);

    @JsonProperty
    private String accessKey = null;

    @JsonProperty
    private String secretAccessKey = null;

    @JsonProperty
    private Region region = null;

    @JsonProperty
    private S3Configuration s3Configuration = null;

    @JsonProperty
    private Integer maxErrorRetry = null;

    @JsonProperty
    private Integer connectionTimeout = null;

    @JsonProperty
    private Integer baseDelay = null;

    @JsonProperty
    private Integer throttledBaseDelay = null;

    @JsonProperty
    private Integer maxBackoff = null;

    public AwsConfig() {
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
    public static void validateAwsConfig(AwsConfig config) throws RuntimeException {

        if (!isEmpty(config.getAccessKey()) && config.getAccessKey()
                .toLowerCase(Locale.ENGLISH).contains("change_me")) {
            LOGGER.error("*** ERROR: 'awsAccessKey' has not been set properly in the config file.");
            throw new RuntimeException("Failed to validate configuration settings for 'awsAccessKey'");
        }

        if (!isEmpty(config.getSecretAccessKey()) && config.getSecretAccessKey()
                .toLowerCase(Locale.ENGLISH).contains("change_me")) {
            LOGGER.error("*** ERROR: 'awsSecretAccessKey' has not been set properly in the config file.");
            throw new RuntimeException("Failed to validate configuration settings for 'awsSecretAccessKey'");
        }

        if (config.getS3Configuration() == null) {
            LOGGER.error("*** ERROR: 's3Configuration' has not been set properly in the config file.");
            throw new RuntimeException("Failed to validate configuration settings for 's3Configuration'");
        }

        try {
            Region.of(config.getRegion());
        } catch (IllegalArgumentException ex) {
            LOGGER.error("*** ERROR: 'awsRegion' has not been set properly in the config file.");
            throw new RuntimeException("Failed to validate configuration settings for 'awsRegion'");
        }
    }
}
