package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import io.vertx.reactivex.core.Vertx;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.Set;

/**
 * Base Class for S3ClientBuilder objects.
 *
 * @param <T> the subclass type
 */
public abstract class BaseS3ClientBuilder<T extends BaseS3ClientBuilder<T>> extends BaseClientBuilder<T> {
    //fields specific to S3 Clients
    private S3MetricRegistry s3MetricRegistry;
    private S3Client s3Client;
    private S3AsyncClient s3AsyncClient;
    private boolean isFactGenerationDisabled = false;
    private static final Set<String> REQUIRED_FIELDS = Sets.newHashSet(
            "s3MetricRegistry", "s3Client", "s3AsyncClient", "messageClient", "messageClientRx");

    /**
     * Construct an S3Client builder.
     * These fields are minimally required to create a valid builder instance.
     *
     * @param vertx            the vertx
     * @param moduleContext    the moduleContext
     * @param dnpHeaderData    the dnpHeaderData
     * @param contextLogger    the contextLogger
     * @param wvAccessControls the wvAccessControls
     */
    protected BaseS3ClientBuilder(Vertx vertx,
                                  ModuleContext moduleContext,
                                  DnpHeaderData dnpHeaderData,
                                  ContextLogger contextLogger,
                                  WvAccessControls wvAccessControls) {
        this.vertx = vertx;
        this.contextLogger = contextLogger;
        this.moduleContext = moduleContext;
        this.dnpHeaderData = dnpHeaderData;
        this.wvAccessControls = wvAccessControls;
        this.getRequiredFields().addAll(REQUIRED_FIELDS);
    }

    protected BaseS3ClientBuilder() {
        this.getRequiredFields().addAll(REQUIRED_FIELDS);
    }

    public T withS3Client(S3Client awsS3Client) {
        this.s3Client = awsS3Client;
        return (T) this;
    }

    public T withS3AsyncClient(S3AsyncClient s3AsyncClient) {
        this.s3AsyncClient = s3AsyncClient;
        return (T) this;
    }

    public T withS3MetricRegistry(S3MetricRegistry s3MetricRegistry) {
        this.s3MetricRegistry = s3MetricRegistry;
        return (T) this;
    }

    public T withFactGenerationDisabled(boolean val) {
        this.isFactGenerationDisabled = val;
        return (T) this;
    }

    public abstract AwsClient build();

    public S3MetricRegistry getS3MetricRegistry() {
        return s3MetricRegistry;
    }

    public S3Client getS3Client() {
        return s3Client;
    }

    public S3AsyncClient getS3AsyncClient() {
        return s3AsyncClient;
    }

    public boolean isFactGenerationDisabled() {
        return isFactGenerationDisabled;
    }
}
