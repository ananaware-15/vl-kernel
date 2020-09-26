package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.vertx.reactivex.core.Context;
import io.vertx.reactivex.core.Vertx;
import jdk.jfr.Event;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.lang.reflect.InvocationTargetException;

public abstract class BaseS3ClientBuilder<T extends BaseS3ClientBuilder<T>> {
    private ModuleContext moduleContext;
    private ContextLogger contextLogger;
    private EventHeaders eventHeaders;
    private Vertx vertx;
    private SchemaValidator schemaValidator;
    private S3MetricRegistry s3MetricRegistry;
    private S3Client s3Client;
    private S3AsyncClient s3AsyncClient;
    private AwsClientConfiguration awsClientConfiguration;
    private WvAccessControls wvAccessControls;


    protected BaseS3ClientBuilder() {}

    protected BaseS3ClientBuilder(Vertx vertx, ModuleContext moduleContext,
                                  EventHeaders eventHeaders, ContextLogger contextLogger) {
        this.vertx = vertx;
        this.contextLogger = contextLogger;
        this.moduleContext = moduleContext;
        this.eventHeaders = eventHeaders;
    }

    public T withVertx(Vertx vertx) {
        this.vertx = vertx;
        return (T) this;
    }

    public T withSchemaValidator(SchemaValidator schemaValidator) {
        this.schemaValidator = schemaValidator;
        return (T) this;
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

    public T withAwsClientConfiguration(AwsClientConfiguration awsClientConfiguration) {
        this.awsClientConfiguration = awsClientConfiguration;
        return (T) this;
    }

    public T withWvAccessControls(WvAccessControls wvAccessControls) {
        this.wvAccessControls = wvAccessControls;
        return (T) this;
    }

    public T withModuleContext(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
        return (T) this;
    }

    public T withEventHeaders(EventHeaders eventHeaders) {
        this.eventHeaders = eventHeaders;
        return (T) this;
    }

    public T withContextLogger(ContextLogger contextLogger) {
        this.contextLogger = contextLogger;
        return (T) this;
    }

    public abstract AwsClient build();

    /**
     * Is the builder fully populated.
     * @return boolean
     */
    public boolean isReady() {
        return this.getContextLogger() != null
            && this.getSchemaValidator() != null
            && this.getS3MetricRegistry() != null
            && this.getAwsClientConfiguration() != null
            && this.getVertx() != null
            && this.getS3Client() != null
            && this.getS3AsyncClient() != null
            && this.getEventHeaders() != null
            && this.getModuleContext() != null;
    }

    //getters
    public Vertx getVertx() {
        return vertx;
    }

    public SchemaValidator getSchemaValidator() {
        return schemaValidator;
    }

    public S3MetricRegistry getS3MetricRegistry() {
        return s3MetricRegistry;
    }

    public S3Client getS3Client() {
        return s3Client;
    }

    public S3AsyncClient getS3AsyncClient() {
        return s3AsyncClient;
    }

    public AwsClientConfiguration getAwsClientConfiguration() {
        return awsClientConfiguration;
    }

    public WvAccessControls getWvAccessControls() {
        return wvAccessControls;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    public EventHeaders getEventHeaders() {
        return eventHeaders;
    }

    public ContextLogger getContextLogger() {
        return contextLogger;
    }
}
