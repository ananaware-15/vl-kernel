package com.tracelink.dnp.sdk.context.worldview.utils;

import org.apache.commons.lang3.ObjectUtils;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.regions.providers.AwsRegionProvider;

import java.util.Optional;

public class AwsUtils {

    private static final Region DEFAULT_REGION = Region.US_EAST_1;

    public static DefaultCredentialsProvider getDefaultCredentials() {
        return DefaultCredentialsProvider.builder().build();
    }

    public static ClientOverrideConfiguration getOverrides() {
        return ClientOverrideConfiguration.builder().build();
    }

    public static ClientOverrideConfiguration getOverrides(RetryPolicy retryPolicy) {
        return ClientOverrideConfiguration.builder().retryPolicy(retryPolicy).build();
    }

    /**
     * Gets Region (region as a string)
     * @param region String representation of Aws {@link Region} object.
     * @return Aws {@link Region object}
     */
    public static Region getRegion(String region) {
        return Optional.ofNullable(region)
                .map(Region::of)
                .orElse(DEFAULT_REGION);

    }

    /**
     * Gets Aws Region with {@link Region} and {@link AwsRegionProvider} objects
     * @param region Aws Region Object
     * @param regionProvider AwsRegionProvider Object
     * @return Aws Region Object
     */
    public static Region getRegion(Region region, AwsRegionProvider regionProvider) {
        return Optional.ofNullable(regionProvider)
                .map(AwsRegionProvider::getRegion)
                .orElse(ObjectUtils.defaultIfNull(region, DEFAULT_REGION));
    }

}
