package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.models.elasticsearch.ElasticsearchConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.core.retry.backoff.BackoffStrategy;
import software.amazon.awssdk.core.retry.conditions.RetryCondition;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.regions.providers.AwsRegionProvider;

public class AwsClientConfiguration {

    private final AwsCredentialsProvider credentialsProvider;
    private final ClientOverrideConfiguration clientOverrides;
    private final Region region;
    private final S3Configuration s3Configuration;
    private final ElasticsearchConfiguration elasticsearchConfiguration;

    /**
     *  Constructor for Provided Config
     * @param builder {@link AwsClientConfigBuilder}
     */
    public AwsClientConfiguration(AwsClientConfigBuilder builder) {
        this.credentialsProvider = builder.awsCredentialsProvider;
        this.clientOverrides = builder.clientOverrides;
        this.region = builder.region;
        this.s3Configuration = builder.s3Configuration;
        this.elasticsearchConfiguration = builder.elasticsearchConfiguration;
    }

    public static AwsClientConfigBuilder builder() {
        return AwsClientConfigBuilder.buildDefaults();
    }

    public AwsCredentialsProvider getCredentialsProvider() {
        return credentialsProvider;
    }

    public ClientOverrideConfiguration getClientOverrides() {
        return clientOverrides;
    }

    public Region getRegion() {
        return region;
    }

    public S3Configuration getS3Configuration() {
        return s3Configuration;
    }

    public ElasticsearchConfiguration getElasticsearchConfiguration() {
        return elasticsearchConfiguration;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }

        if (!(other instanceof AwsClientConfiguration)) {
            return false;
        }

        AwsClientConfiguration that = (AwsClientConfiguration) other;

        return new EqualsBuilder()
                .append(credentialsProvider, that.credentialsProvider)
                .append(clientOverrides, that.clientOverrides)
                .append(region, that.region)
                .append(s3Configuration, that.s3Configuration)
                .append(elasticsearchConfiguration, that.elasticsearchConfiguration)
                .isEquals();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder(17, 37)
                .append(credentialsProvider)
                .append(clientOverrides)
                .append(region)
                .append(s3Configuration)
                .append(elasticsearchConfiguration)
                .toHashCode();
    }

    /*
        BUILDER
     */

    public static class AwsClientConfigBuilder {

        private ContextLogger contextLogger;
        private static final int DEFAULT_MAX_ERROR_RETRY = 3;
        private static final int DEFAULT_CONNECTION_TIMEOUT = 10000;
        private static final DefaultCredentialsProvider DEFAULT_CREDENTIALS_PROVIDER = AwsUtils.getDefaultCredentials();
        private static final Region DEFAULT_REGION = Region.US_EAST_1;

        private AwsCredentialsProvider awsCredentialsProvider = null;
        private AwsRegionProvider regionProvider = null;
        private ClientOverrideConfiguration clientOverrides = null;
        private Region region = null;
        private S3Configuration s3Configuration = null;
        private ElasticsearchConfiguration elasticsearchConfiguration = null;
        private Integer maxErrorRetry = null;
        private Integer connectionTimeout = null;
        private Integer socketTimeout = null;
        private RetryCondition customRetryCondition = null;
        private BackoffStrategy customBackoffStrategy = null;
        private Integer baseDelay = null;
        private Integer throttledBaseDelay = null;
        private Integer maxBackoff = null;

        public static AwsClientConfigBuilder buildDefaults() {
            return new AwsClientConfigBuilder();
        }

        /**
         * AwsClientConfiguration build executor
         * @return {@link AwsClientConfiguration}
         * @throws InternalServerErrorException {@link InternalServerErrorException}
         */
        public final AwsClientConfiguration build() throws InternalServerErrorException {
            if (s3Configuration == null
                    && elasticsearchConfiguration == null) {
                throw new InternalServerErrorException("Either elasticsearch or S3 Configuration need to be present. "
                        + "Can't Build AWS Client");
            }
            this.awsCredentialsProvider = DEFAULT_CREDENTIALS_PROVIDER;

            final RetryPolicy retryPolicy = TLRetryPolicy.builder(contextLogger)
                    .withCustomRetryCondition(customRetryCondition)
                    .withCustomBackoffStrategy(customBackoffStrategy)
                    .withBaseDelay(baseDelay)
                    .withMaxBackoff(maxBackoff)
                    .withMaxError(ObjectUtils.defaultIfNull(maxErrorRetry, DEFAULT_MAX_ERROR_RETRY))
                    .build();

            this.clientOverrides = ObjectUtils.defaultIfNull(clientOverrides, AwsUtils.getOverrides(retryPolicy));
            this.region = AwsUtils.getRegion(region, regionProvider);

            return new AwsClientConfiguration(this);
        }


        /**
         * Takes Json Configuration as a Parameters
         * @param config {@link AwsConfigSchema}
         * @return Chainable instance of {@link AwsClientConfigBuilder}
         */
        public AwsClientConfigBuilder withAwsConfig(AwsConfigSchema config) {
            this.region = AwsUtils.getRegion(config.getRegion());
            this.s3Configuration = config.getS3Configuration();
            this.elasticsearchConfiguration = config.getElasticsearchConfiguration();
            this.maxErrorRetry = config.getMaxErrorRetry();
            this.connectionTimeout = config.getConnectionTimeout();
            this.socketTimeout = config.getSocketTimeout();
            this.baseDelay = config.getBaseDelay();
            this.throttledBaseDelay = config.getThrottledBaseDelay();
            this.maxBackoff = config.getMaxBackoff();
            return this;
        }

        public AwsClientConfigBuilder withContextLogger(ContextLogger contextLogger) {
            this.contextLogger = contextLogger;
            return this;
        }

        public AwsClientConfigBuilder withAwsCredentialsProvider(
                AwsCredentialsProvider awsCredentialsProvider) {
            this.awsCredentialsProvider = awsCredentialsProvider;
            return this;
        }


        public AwsClientConfigBuilder withAwsRegionProvider(AwsRegionProvider regionProvider) {
            this.regionProvider = regionProvider;
            return this;
        }

        public AwsClientConfigBuilder withClientOverrides(ClientOverrideConfiguration clientOverrides) {
            this.clientOverrides = clientOverrides;
            return this;
        }

        public AwsClientConfigBuilder withRegion(Region region) {
            this.region = region;
            return this;
        }

        public AwsClientConfigBuilder withS3Configuration(S3Configuration s3Configuration) {
            this.s3Configuration = s3Configuration;
            return this;
        }

        public AwsClientConfigBuilder withElasticsearchConfiguration(ElasticsearchConfiguration
                                                                             elasticsearchConfigurationConfiguration) {
            this.elasticsearchConfiguration = elasticsearchConfiguration;
            return this;
        }

        public AwsClientConfigBuilder withMaxErrorRetry(Integer maxErrorRetry) {
            this.maxErrorRetry = maxErrorRetry;
            return this;
        }

        public AwsClientConfigBuilder withConnectionTimeout(Integer connectionTimeout) {
            this.connectionTimeout = connectionTimeout;
            return this;
        }

        public AwsClientConfigBuilder withRetryCondition(RetryCondition retryCondition) {
            this.customRetryCondition = retryCondition;
            return this;
        }

        public AwsClientConfigBuilder withBackoffStrategy(BackoffStrategy backoffStrategy) {
            this.customBackoffStrategy = backoffStrategy;
            return this;
        }

        public AwsClientConfigBuilder withBaseDelay(Integer baseDelay) {
            this.baseDelay = baseDelay;
            return this;
        }

        public AwsClientConfigBuilder withThrottledBaseDelay(Integer throttledBaseDelay) {
            this.throttledBaseDelay = throttledBaseDelay;
            return this;
        }

        public AwsClientConfigBuilder withMaxBackoff(Integer maxBackoff) {
            this.maxBackoff = maxBackoff;
            return this;
        }

    }


}

