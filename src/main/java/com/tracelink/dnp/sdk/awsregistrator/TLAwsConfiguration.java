package com.tracelink.dnp.sdk.awsregistrator;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.awsregistrator.models.TLAwsConfigurationParams;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.utils.functional.Try;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class TLAwsConfiguration {

    private final Map<Region, S3Client> s3ClientsByRegion;
    private final Map<Region, S3ClientRx> s3RxClientsByRegion;

    private Boolean isInitialized;
    private DefaultCredentialsProvider awsCredentialsProvider;
    private ClientOverrideConfiguration clientConfiguration;
    private Region defaultRegion;
    private S3Configuration s3Configuration;
    private ContextLogger contextLogger;
    private String dataspace;

    /**
     * Constructor initialize values
     * @param contextLogger Logger to use with the aws client
     */
    public TLAwsConfiguration(ContextLogger contextLogger) {
        s3ClientsByRegion = Maps.newHashMap();
        s3RxClientsByRegion = Maps.newHashMap();
        isInitialized = false;
        awsCredentialsProvider = null;
        clientConfiguration = null;
        defaultRegion = Region.US_EAST_1;
        this.contextLogger = contextLogger;
    }

    public static TLAwsConfigurationBuilder builder(ContextLogger contextLogger) {
        return TLAwsConfigurationBuilder.standard(contextLogger);
    }

    /**
     * Initialize the AWS hub.
     *
     * @param initializationParams - Initialize manager with proper settings. Called from builder.
     */
    void initialize(TLAwsConfigurationParams initializationParams) {
        this.awsCredentialsProvider = initializationParams.getAwsCredentialsProvider();
        this.defaultRegion = initializationParams.getDefaultRegion();
        this.clientConfiguration = initializationParams.getClientConfiguration();
        this.s3Configuration = initializationParams.getS3Configuration();
    }

    /**
     * Get S3 Client by default region.
     *
     * @return S3 Client
     */
    public S3Client s3Client() {
        return Try.of(() -> s3Client(defaultRegion)).orElse((S3Client) null);
    }

    /**
     * Get S3 Client by default region.
     *
     * @param region - Region in which to create the S3 client.
     * @return S3 Client
     * @throws InternalException - If no s3 configuration supplied throw internal exception.
     */
    public S3Client s3Client(Region region) throws InternalException {
        if (s3Configuration == null) {
            throw new InternalException("Cannot get S3 as no bucket configuration has "
                    + "been set! call setS3Configuration()");
        }

        if (s3ClientsByRegion.containsKey(region)) {
            return s3ClientsByRegion.get(region);
        }

        S3Client s3 = new S3ClientImpl(awsCredentialsProvider, clientConfiguration,
                region, s3Configuration, contextLogger);
        s3ClientsByRegion.put(region, s3);
        return s3;
    }

    /**
     * Get S3 Client by default region.
     *
     * @return S3 Client
     */
    public S3ClientRx s3ClientRx() {
        return Try.of(() -> s3ClientRx(defaultRegion)).orElse((S3ClientRx) null);
    }

    /**
     * Get S3 Client by default region.
     *
     * @param region - Region in which to create the S3 client.
     * @return S3 Client
     * @throws InternalException - If no s3 configuration supplied throw internal exception.
     */
    public S3ClientRx s3ClientRx(Region region) throws InternalException {
        if (s3Configuration == null) {
            throw new InternalException("Cannot get S3 as no bucket configuration has "
                    + "been set! call setS3Configuration()");
        }

        if (s3RxClientsByRegion.containsKey(region)) {
            return s3RxClientsByRegion.get(region);
        }

        S3ClientRx s3 = new S3ClientRxImpl(awsCredentialsProvider, clientConfiguration,
                region, s3Configuration, contextLogger);
        s3RxClientsByRegion.put(region, s3);
        return s3;
    }

    public String getDataspace() {
        return dataspace;
    }
}
