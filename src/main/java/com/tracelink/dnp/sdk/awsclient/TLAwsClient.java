package com.tracelink.dnp.sdk.awsclient;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.AWSClient;
import com.tracelink.dnp.api.context.S3Client;
import com.tracelink.dnp.api.context.S3ClientRx;
import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.context.SQSSubscriber;
import com.tracelink.dnp.sdk.awsclient.models.S3Configuration;
import com.tracelink.dnp.sdk.awsclient.models.TLAwsClientParams;
import com.tracelink.dnp.sdk.awsclient.sqsutils.SQSSubscriberIml;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.regions.Region;

import java.util.Map;

public class TLAwsClient implements AWSClient {

    private final Map<Region, SQSClient> sqsClientsByRegion;
    private final Map<Region, S3Client> s3ClientsByRegion;
    private final Map<Region, S3ClientRx> s3RxClientsByRegion;

    private Boolean isInitialized;
    private DefaultCredentialsProvider awsCredentialsProvider;
    private ClientOverrideConfiguration clientConfiguration;
    private Region defaultRegion;
    private S3Configuration s3Configuration;
    private ContextLogger contextLogger;

    /**
     * Constructor initialize values
     * @param contextLogger Logger to use with the aws client
     */
    public TLAwsClient(ContextLogger contextLogger) {
        sqsClientsByRegion = Maps.newHashMap();
        s3ClientsByRegion = Maps.newHashMap();
        s3RxClientsByRegion = Maps.newHashMap();
        isInitialized = false;
        awsCredentialsProvider = null;
        clientConfiguration = null;
        defaultRegion = Region.US_EAST_1;
        this.contextLogger = contextLogger;
    }

    public static TLAwsClientBuilder builder(ContextLogger contextLogger) {
        return TLAwsClientBuilder.standard(contextLogger);
    }

    /**
     * Initialize the AWS hub.
     *
     * @param initializationParams - Initialize manager with proper settings. Called from builder.
     */
    void initialize(TLAwsClientParams initializationParams) {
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
    @Override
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

        S3Client s3 = new TLS3ClientImpl(awsCredentialsProvider, clientConfiguration,
                region, s3Configuration, contextLogger);
        s3ClientsByRegion.put(region, s3);
        return s3;
    }

    /**
     * Get S3 Client by default region.
     *
     * @return S3 Client
     */
    @Override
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

        S3ClientRx s3 = new TLS3ClientRxImpl(awsCredentialsProvider, clientConfiguration, region, s3Configuration);
        s3RxClientsByRegion.put(region, s3);
        return s3;
    }

    /**
     * Get SQS Client by default region.
     *
     * @return SQS Client
     */
    @Override
    public SQSClient sqsClient() {
        return sqsClient(defaultRegion);
    }

    /**
     * Get SQS Client by region.
     *
     * @param region - Region in which to create the SQS client.
     * @return SQS Client
     */
    public SQSClient sqsClient(Region region) {
        if (sqsClientsByRegion.containsKey(region)) {
            return sqsClientsByRegion.get(region);
        }

        SQSClient sqs = new TLSqsClientImpl(awsCredentialsProvider, clientConfiguration, region);
        sqsClientsByRegion.put(region, sqs);
        return sqs;
    }

    /**
     *
     *  Since creating SQSSubscriberIml object is almost nothing, so for now
     *  every time call this method will return a new SQSSubscriber instance
     *  Which will allow users can subscribe more than one queues
     *
     * Get SQS Subscriber
     * @return a new Subscriber
     */
    @Override
    public SQSSubscriber sqsSubscriber() {
        return new SQSSubscriberIml(sqsClient());
    }
}
