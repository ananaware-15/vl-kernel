package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import io.vertx.reactivex.core.Vertx;


/**
 * Builder class to be used when building an instance of S3Client
 *
 * @see S3ClientImpl::build
 */
public class S3ClientBuilder extends BaseS3ClientBuilder<S3ClientBuilder> {
    private PolicyClient policyClient;

    public S3ClientBuilder(Vertx vertx, ModuleContext moduleContext, EventHeaders eventHeaders,
                           ContextLogger contextLogger) {
        super(vertx, moduleContext, eventHeaders, contextLogger);
    }

    public S3ClientBuilder() {}

    /**
     * Returns true if this Builder object is ready to be used
     * for building an S3Client instance.
     *
     * @return true or false
     */
    public boolean isReady() {
        return super.isReady()
                && this.policyClient != null;
    }


    /**
     * Set the policyClient to use on this builder
     * @param policyClient the policy client to use
     * @return S3ClientBuilder
     */
    public S3ClientBuilder withPolicyClient(PolicyClient policyClient) {
        this.policyClient = policyClient;
        return this;
    }

    //getters
    public PolicyClient getPolicyClient() {
        return policyClient;
    }


    /**
     * Builds an S3Client instance by passing this builder object to the
     * S3ClientImpl.build method.
     *
     * @return S3Client
     */
    @Override
    public S3Client build() {
        return S3ClientImpl.build(this);
    }


    @Override
    public String toString() {
        return "S3ClientBuilder{"
                + " contextLogger=" + this.getContextLogger()
                + ", policyClient=" + this.getPolicyClient()
                + ", vertx=" + this.getVertx()
                + ", schemaValidator=" + this.getSchemaValidator()
                + ", s3MetricRegistry=" + this.getS3MetricRegistry()
                + ", s3Client=" + this.getS3Client()
                + ", s3AsyncClient=" + this.getS3AsyncClient()
                + ", awsClientConfiguration=" + this.getAwsClientConfiguration()
                + ", moduleContext=" + this.getModuleContext()
                + ", eventHeaders=" + this.getEventHeaders()
                + ", wvAccessControls=" + this.getWvAccessControls()
                + '}';
    }

}