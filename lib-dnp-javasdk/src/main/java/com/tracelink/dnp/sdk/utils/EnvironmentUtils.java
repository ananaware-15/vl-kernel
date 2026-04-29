package com.tracelink.dnp.sdk.utils;

import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;

import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer.DEFAULT_MPF_COMPRESSION_TYPE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_MPF_MESSAGE_STATE_EXPIRY;

public class EnvironmentUtils {

    private static final boolean WV_ENABLE =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("WV_ENABLE", false);
    private static final boolean LAKEHOUSE_ENABLED =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("LAKEHOUSE_ENABLED", false);
    private static final String LAKEHOUSE_HOST =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("LAKEHOUSE_HOST", "kube-starrocks-fe-service");
    private static final int LAKEHOUSE_PORT =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("LAKEHOUSE_PORT", 9030);
    private static final int LAKEHOUSE_MAX_POOL_SIZE =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("LAKEHOUSE_MAX_POOL_SIZE", 20);
    private static final int LAKEHOUSE_MAX_WAIT_QUEUE_SIZE =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("LAKEHOUSE_MAX_WAIT_QUEUE_SIZE", 500);
    private static final String LAKEHOUSE_USER =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("LAKEHOUSE_USER", StringUtils.EMPTY);
    private static final String LAKEHOUSE_PASSWORD =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("LAKEHOUSE_PASSWORD", StringUtils.EMPTY);
    private static final List<String> EXCLUDE_TLDB_FOR_APPS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("EXCLUDE_TLDB_FOR_APPS", new ArrayList<>());
    private static final int EVENT_PROCESSOR_BUFFER_SIZE =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("EVENT_PROCESSOR_BUFFER_SIZE", 256);
    private static final int MESSAGE_RETRIES =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MESSAGE_RETRIES", 3);
    private static final long MESSAGE_BACKOFF_MS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MESSAGE_BACKOFF_MS", 100);
    private static final int DEFAULT_PARK_MESSAGE_MAX_RETRY_COUNT =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("DEFAULT_PARK_MESSAGE_MAX_RETRY_COUNT", 6);
    // Default for the delay to accumulate to one day is 64800 sec/(1+2+4+8)~=12343 sec.
    private static final long DEFAULT_PARK_MESSAGE_BACKOFF_SECONDS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("DEFAULT_PARK_MESSAGE_BACKOFF_SECONDS", 150);
    private static final List<String> MPF_RETRYABLE_EXCEPTIONS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MPF_RETRYABLE_EXCEPTIONS", new ArrayList<>());
    private static final String MPF_NON_RETRYABLE_EXCEPTIONS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MPF_NON_RETRYABLE_EXCEPTIONS",
                    StringUtils.EMPTY);
    private static final long DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_COUNT =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("DEFAULT_APPCONFIG_EXCEPTION_RETRY_COUNT", 5L);
    private static final long DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_INITIAL_DELAY_MS =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue(
                    "DEFAULT_APPCONFIG_EXCEPTION_RETRY_INITIAL_DEALY_MS", 2000L);
    private static final int MESSAGE_STATIC_URL_EXPIRY_MINUTES =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MESSAGE_STATIC_URL_EXPIRY_MINUTES", 1);
    private static final int MESSAGE_TRANSFER_URL_EXPIRY_MINUTES =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MESSAGE_TRANSFER_URL_EXPIRY_MINUTES", 1);
    private static final int MESSAGE_STATE_CACHE_EXPIRY_MINUTES =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MESSAGE_STATE_CACHE_EXPIRY_MINUTES",
                    DEFAULT_MPF_MESSAGE_STATE_EXPIRY);
    private static final String MESSAGE_PRODUCER_COMPRESSION_TYPE = com.tracelink.dnp.adminutils.sdk.EnvironmentUtils
                    .getValue("MESSAGE_PRODUCER_COMPRESSION_TYPE", DEFAULT_MPF_COMPRESSION_TYPE.name);
    private static final long MAX_PAYLOAD_SIZE_KB =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("MAX_PAYLOAD_SIZE_KB", 500000L);
    private static final long WARN_PAYLOAD_SIZE_KB =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("WARN_PAYLOAD_SIZE_KB", 100L);

    private static final String DEPLOYMENT_NAME =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("DEPLOYMENT_NAME", StringUtils.EMPTY);
    private static final String CLUSTER_NAME =
            com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue("CLUSTER", "local");

    /**
     * Gets the default number of retries for exception thrown by app-config not found in redis
     * @return  appConfigExceptionRetryCount
     */
    public static long getDefaultAppConfigExceptionRetryCount() {
        return DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_COUNT;
    }

    /**
     * Gets the default initial delay before retrying the exception caused by app-config not found in redis
     * @return  initial delay for retying for exception thrown by app-config not found in redis
     */
    public static long getDefaultAppConfigExceptionRetryInitialDelayMs() {
        return DEFAULT_MPF_APPCONFIG_EXCEPTION_RETRY_INITIAL_DELAY_MS;
    }

    /**
     * Get the current namespace (aka environment).
     *
     * @return Namespace
     */
    public static String getNamespace() {
        return com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getNamespace();
    }

    /**
     * Get the current cluster (e.g. devkubvir).
     *
     * @return Cluster
     */
    public static String getCluster() {
        return CLUSTER_NAME;
    }

    /**
     * Determines if the worldview sidecar in enabled.
     *
     * @return true if the app is deployed with worldview sidecar. False otherwise.
     */
    public static boolean isWvEnabled() {
        return WV_ENABLE;
    }

    /**
     * Determines if the LakeHouse sidecar in enabled.
     *
     * @return true if the app is deployed with LakeHouse sidecar. False otherwise.
     */
    public static boolean isLakeHouseEnabled() {
        return LAKEHOUSE_ENABLED;
    }

    public static String getLakeHouseHost() {
        return LAKEHOUSE_HOST;
    }

    public static String getLakeHousePassword() {
        return LAKEHOUSE_PASSWORD;
    }

    public static String getLakeHouseUser() {
        return LAKEHOUSE_USER;
    }

    public static int getLakeHousePort() {
        return LAKEHOUSE_PORT;
    }

    public static int getLakeHousePoolSize() {
        return LAKEHOUSE_MAX_POOL_SIZE;
    }

    public static int getLakehouseMaxWaitQueueSize() {
        return LAKEHOUSE_MAX_WAIT_QUEUE_SIZE;
    }


    /**
     * Gets the list of application names that should not create a TLDB client if WV_ENABLE is true
     *
     * @return List of application names
     */
    public static List<String> getExcludeTldbForApps() {
        return EXCLUDE_TLDB_FOR_APPS;
    }

    /**
     * Gets the size of the event buffer for the processors
     *
     * @return Size of buffers
     */
    public static int getEventProcessorBufferSize() {
        return EVENT_PROCESSOR_BUFFER_SIZE;
    }

    /**
     * Gets the number of in pod retries in case of retryable exception is thrown
     *
     * @return Number of in pod retries in case of retryable exception is thrown
     */
    public static int getMessageRetries() {
        return MESSAGE_RETRIES;
    }

    /**
     * Gets the parkBackOffDelay in milliseconds to exponentially grow wait time between each retry until max retry
     * count is reached at pod level.
     *
     * @return parkBackOffDelay in milliseconds to exponentially grow wait time between in pod retries.
     */
    public static long getMessageBackoffMs() {
        return MESSAGE_BACKOFF_MS;
    }

    /**
     * Gets the default number of 'across' pod retries in case retryable exception is thrown
     *
     * @return Gets the default number of 'across' pod retries in case retryable exception is thrown
     */
    public static int getDefaultParkMessageMaxRetryCount() {
        return DEFAULT_PARK_MESSAGE_MAX_RETRY_COUNT;
    }

    /**
     * Default parkBackOffDelay in secs to exponentially grow wait time between each retry until max park message retry
     * count is reached for 'across' pod retries.
     *
     * @return Default parkBackOffDelay in secs to exponentially grow wait time for 'across' pod retries
     */
    public static long getDefaultParkMessageBackoffSeconds() {
        return DEFAULT_PARK_MESSAGE_BACKOFF_SECONDS;
    }

    /**
     * Gets the list of MPF Retryable exceptions
     *
     * @return List of canonical exception classes
     */
    public static List<String> getMpfRetryableExceptions() {
        return MPF_RETRYABLE_EXCEPTIONS;
    }

    /**
     * Gets the list of MPF Non Retryable exceptions
     *
     * @return List of canonical exception classes
     */
    public static String getMpfNonRetryableExceptions() {
        return MPF_NON_RETRYABLE_EXCEPTIONS;
    }

    /**
     * Gets the deployment name
     *
     * @return a String denoting the deployment name
     */
    public static String getDeploymentName() {
        return DEPLOYMENT_NAME;
    }

    /**
     * Gets the value in minutes for pre-signed URL expiry for the static bucket.
     *
     * @return Value in minutes
     */
    public static int getMessageStaticUrlExpiryMinutes() {
        return MESSAGE_STATIC_URL_EXPIRY_MINUTES;
    }

    /**
     * Gets the value in minutes for pre-signed URL expiry for the transfer bucket.
     *
     * @return Value in minutes
     */
    public static int getMessageTransferUrlExpiryMinutes() {
        return MESSAGE_TRANSFER_URL_EXPIRY_MINUTES;
    }

    /**
     * Gets the value in minutes for message state cache expiry
     *
     * @return Value in minutes
     */
    public static int getMessageStateCacheExpiryMinutes() {
        return MESSAGE_STATE_CACHE_EXPIRY_MINUTES;
    }

    public static String getMessageProducerCompressionType() {
        return MESSAGE_PRODUCER_COMPRESSION_TYPE;
    }

    /**
     * Gets maximum allowed payload size number
     *
     * @return maximum allowed payload size in Kb
     */
    public static long getMaxPayloadSizeKb() {
        return MAX_PAYLOAD_SIZE_KB;
    }

    /**
     * Gets payload size number to throw a warning
     *
     * @return payload size in Kb before warning is thrown
     */
    public static long getWarnPayloadSizeKb() {
        return WARN_PAYLOAD_SIZE_KB;
    }

    /**
     * Get a String value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    @Deprecated(since = "Use com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue() instead")
    public static String getValue(String name, String def) {
        return com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue(name, def);
    }

    /**
     * Get an integer value from the environment variables.
     *
     * @param name - Name of the environment variable
     * @param def  - Default value if the variable is not defined
     * @return The value of the variable, or {@code def} if variable is not defined
     */
    @Deprecated(since = "Use com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue() instead")
    public static int getValue(String name, int def) {
        return com.tracelink.dnp.adminutils.sdk.EnvironmentUtils.getValue(name, def);
    }
}
