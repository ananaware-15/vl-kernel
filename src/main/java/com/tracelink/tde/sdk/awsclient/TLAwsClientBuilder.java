package com.tracelink.tde.sdk.awsclient;

import com.tracelink.tde.sdk.awsclient.models.AwsConfig;
import com.tracelink.tde.sdk.awsclient.models.S3Configuration;
import com.tracelink.tde.sdk.awsclient.models.TLAwsClientParams;
import com.tracelink.tde.sdk.exceptions.InternalException;
import com.tracelink.tde.sdk.utils.Utils;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.core.retry.backoff.BackoffStrategy;
import software.amazon.awssdk.core.retry.conditions.RetryCondition;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.profiles.ProfileFile.Type;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.regions.providers.AwsRegionProvider;

import java.io.File;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

import static org.apache.commons.lang3.StringUtils.isEmpty;

public class TLAwsClientBuilder {

    private static final int DEFAULT_MAX_ERROR_RETRY = 10;
    private static final int DEFAULT_CONNECTION_TIMEOUT = 10000;
    private static final DefaultCredentialsProvider DEFAULT_AWS_CREDENTIALS_PROVIDER = defaultCreds();
    private static final Region DEFAULT_REGION = Region.US_EAST_1;

    private ProfileCredentialsProvider awsCredentialsProvider = null;
    private AwsRegionProvider awsRegionProvider = null;
    private ClientOverrideConfiguration customClientOverrideConfiguration = null;
    private Region defaultRegion = null;
    private S3Configuration s3Configuration = null;
    private Integer maxErrorRetry = null;
    private Integer connectionTimeout = null;
    private RetryCondition customRetryCondition = null;
    private BackoffStrategy customBackoffStrategy = null;
    private Integer baseDelay = null;
    private Integer throttledBaseDelay = null;
    private Integer maxBackoff = null;

    private static DefaultCredentialsProvider defaultCreds() {
//        // Try to determine the credentials file
//        //File creds = Utils.findAwsCredentials();
//        File creds = new File("/home/root/.aws/credentials");
//        if (!creds.exists()) {
//           return ProfileCredentialsProvider.builder().build();
//        }
//        ProfileFile profileFile = ProfileFile.builder()
//                .content(creds.toPath())
//                .type(Type.CREDENTIALS)
//                .build();
//
//        return ProfileCredentialsProvider.builder()
//                .profileFile(profileFile)
//                .build();
        return DefaultCredentialsProvider.builder().build();
    }

    private TLAwsClientBuilder() {
    }

    private static  <T> T orElse(T item, T defaultItem) {
        return Optional.ofNullable(item).orElse(defaultItem);
    }

    private static <T> T orElse(T item, Supplier<T> supplier) {
        Objects.requireNonNull(supplier);
        return Optional.ofNullable(item).orElse(supplier.get());
    }

    /**
     * @return Create new instance of builder with all defaults set.
     */
    public static TLAwsClientBuilder standard() {
        return new TLAwsClientBuilder();
    }

    /**
     * Creates and initializes the AWS manager class.
     * @return New AWS Manager
     * @throws InternalException - Fails if s3configuration is null
     */
    public final TLAwsClient build() throws InternalException {
        if (s3Configuration == null) {
            throw new InternalException("Cannot build AwsManager without a S3 configuration");
        }

        TLAwsClientParams params = new TLAwsClientParams();
        params.setAwsCredentialsProvider(DEFAULT_AWS_CREDENTIALS_PROVIDER);
        final RetryPolicy retryPolicy = TLRetryPolicy.builder()
                .withCustomRetryCondition(customRetryCondition)
                .withCustomBackoffStrategy(customBackoffStrategy)
                .withBaseDelay(baseDelay)
                .withMaxBackoff(maxBackoff)
                .withMaxError(orElse(maxErrorRetry, DEFAULT_MAX_ERROR_RETRY))
                .build();

        ClientOverrideConfiguration buildClientOverrideConfiguration =
                orElse(customClientOverrideConfiguration, ClientOverrideConfiguration.builder()
                        .retryPolicy(retryPolicy)
                        .build()
        );

        params.setClientConfiguration(buildClientOverrideConfiguration);
        params.setS3Configuration(this.s3Configuration);
        params.setDefaultRegion(Optional.ofNullable(this.awsRegionProvider)
                .map(AwsRegionProvider::getRegion)
                .orElse(orElse(this.defaultRegion, DEFAULT_REGION))
        );

        TLAwsClient awsManager = new TLAwsClient();
        awsManager.initialize(params);
        return awsManager;
    }

    public ProfileCredentialsProvider getAwsCredentialsProvider() {
        return awsCredentialsProvider;
    }

    public void setAwsCredentialsProvider(ProfileCredentialsProvider awsCredentialsProvider) {
        this.awsCredentialsProvider = awsCredentialsProvider;
    }

    public TLAwsClientBuilder withAwsCredentialsProvider(ProfileCredentialsProvider awsCredentialsProvider) {
        setAwsCredentialsProvider(awsCredentialsProvider);
        return this;
    }

    public AwsRegionProvider getAwsRegionProvider() {
        return awsRegionProvider;
    }

    public void setAwsRegionProvider(AwsRegionProvider awsRegionProvider) {
        this.awsRegionProvider = awsRegionProvider;
    }

    public TLAwsClientBuilder withAwsRegionProvider(AwsRegionProvider awsRegionProvider) {
        setAwsRegionProvider(awsRegionProvider);
        return this;
    }

    public Region getDefaultRegion() {
        return defaultRegion;
    }

    public void setDefaultRegion(Region defaultRegion) {
        this.defaultRegion = defaultRegion;
    }

    public TLAwsClientBuilder withDefaultRegion(Region defaultRegion) {
        setDefaultRegion(defaultRegion);
        return this;
    }

    public S3Configuration getS3Configuration() {
        return s3Configuration;
    }

    public void setS3Configuration(S3Configuration s3Configuration) {
        this.s3Configuration = s3Configuration;
    }

    public TLAwsClientBuilder withS3Configuration(S3Configuration s3Configuration) {
        setS3Configuration(s3Configuration);
        return this;
    }

    public Integer getMaxErrorRetry() {
        return maxErrorRetry;
    }

    public void setMaxErrorRetry(Integer maxErrorRetry) {
        this.maxErrorRetry = maxErrorRetry;
    }

    public TLAwsClientBuilder withMaxErrorRetry(Integer maxErrorRetry) {
        setMaxErrorRetry(maxErrorRetry);
        return this;
    }

    public Integer getConnectionTimeout() {
        return connectionTimeout;
    }

    public void setConnectionTimeout(Integer connectionTimeout) {
        this.connectionTimeout = connectionTimeout;
    }

    public TLAwsClientBuilder withConnectionTimeout(Integer connectionTimeout) {
        setConnectionTimeout(connectionTimeout);
        return this;
    }

    public ClientOverrideConfiguration getCustomClientOverrideConfiguration() {
        return customClientOverrideConfiguration;
    }

    public void setCustomClientOverrideConfiguration(ClientOverrideConfiguration customClientOverrideConfiguration) {
        this.customClientOverrideConfiguration = customClientOverrideConfiguration;
    }

    public TLAwsClientBuilder
            withCustomClientOverrideConfiguration(ClientOverrideConfiguration customClientOverrideConfiguration) {
        setCustomClientOverrideConfiguration(customClientOverrideConfiguration);
        return this;
    }

    public RetryCondition getCustomRetryCondition() {
        return customRetryCondition;
    }

    public void setCustomRetryCondition(RetryCondition customRetryCondition) {
        this.customRetryCondition = customRetryCondition;
    }

    public TLAwsClientBuilder withCustomRetryCondition(RetryCondition customRetryCondition) {
        setCustomRetryCondition(customRetryCondition);
        return this;
    }

    public BackoffStrategy getCustomBackoffStrategy() {
        return customBackoffStrategy;
    }

    public void setCustomBackoffStrategy(BackoffStrategy customBackoffStrategy) {
        this.customBackoffStrategy = customBackoffStrategy;
    }

    public TLAwsClientBuilder withCustomBackoffStrategy(BackoffStrategy customBackoffStrategy) {
        setCustomBackoffStrategy(customBackoffStrategy);
        return this;
    }

    public Integer getBaseDelay() {
        return baseDelay;
    }

    public void setBaseDelay(Integer baseDelay) {
        this.baseDelay = baseDelay;
    }

    public TLAwsClientBuilder withBaseDelay(Integer baseDelay) {
        setBaseDelay(baseDelay);
        return this;
    }

    public Integer getThrottledBaseDelay() {
        return throttledBaseDelay;
    }

    public void setThrottledBaseDelay(Integer throttledBaseDelay) {
        this.throttledBaseDelay = throttledBaseDelay;
    }

    public TLAwsClientBuilder withThrottledBaseDelay(Integer throttledBaseDelay) {
        setThrottledBaseDelay(throttledBaseDelay);
        return this;
    }

    public Integer getMaxBackoff() {
        return maxBackoff;
    }

    public void setMaxBackoff(Integer maxBackoff) {
        this.maxBackoff = maxBackoff;
    }

    public TLAwsClientBuilder withMaxBackoff(Integer maxBackoff) {
        setMaxBackoff(maxBackoff);
        return this;
    }

    /**
     * Take in a complete settings object and fill in builder parameters.
     * @param awsConfig - Configuration settings
     */
    public void setAwsConfig(AwsConfig awsConfig) {

        setDefaultRegion(Optional.ofNullable(awsConfig.getRegion()).map(Region::of).orElse(Region.US_EAST_1));
        setS3Configuration(awsConfig.getS3Configuration());
        setMaxErrorRetry(awsConfig.getMaxErrorRetry());
        setConnectionTimeout(awsConfig.getConnectionTimeout());
        setBaseDelay(awsConfig.getBaseDelay());
        setThrottledBaseDelay(awsConfig.getThrottledBaseDelay());
        setMaxBackoff(awsConfig.getMaxBackoff());
    }

    public TLAwsClientBuilder withAwsConfig(AwsConfig awsConfig) {
        setAwsConfig(awsConfig);
        return this;
    }

}
