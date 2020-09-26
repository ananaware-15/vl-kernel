package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Observable;
import io.vertx.reactivex.core.Vertx;
import jdk.jfr.Event;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.function.Function;

import static java.util.Objects.isNull;

/**
 * Builder class to be used when building an instance of S3ClientRx
 *
 * @see S3ClientRxImpl::build
 */
public class S3ClientRxBuilder extends BaseS3ClientBuilder<S3ClientRxBuilder> {
    private PolicyClientRx policyClientRx;

    public S3ClientRxBuilder(Vertx vertx, ModuleContext moduleContext, EventHeaders eventHeaders,
                             ContextLogger contextLogger) {
        super(vertx, moduleContext, eventHeaders, contextLogger);
    }

    public S3ClientRxBuilder() {}

    /**
     * Returns true if this Builder object is ready to be used
     * for building an S3ClientRx instance.
     *
     * @return true or false
     */
    public boolean isReady() {
        return super.isReady()
                && this.policyClientRx != null;
    }


    /**
     * Set the policyClientRx to use on this builder
     * @param policyClientRx the policy client to use
     * @return S3ClientRxBuilder
     */
    public S3ClientRxBuilder withPolicyClientRx(PolicyClientRx policyClientRx) {
        this.policyClientRx = policyClientRx;
        return this;
    }

    //getters
    public PolicyClientRx getPolicyClientRx() {
        return policyClientRx;
    }


    /**
     * Builds an S3ClientRx instance by passing this builder object to the
     * S3ClientRxImpl.build method.
     *
     * @return S3ClientRx
     */
    @Override
    public S3ClientRx build() {
        return S3ClientRxImpl.build(this);
    }


    @Override
    public String toString() {
        return "S3ClientRxBuilder{"
                + " contextLogger=" + this.getContextLogger()
                + ", policyClientRx=" + this.getPolicyClientRx()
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