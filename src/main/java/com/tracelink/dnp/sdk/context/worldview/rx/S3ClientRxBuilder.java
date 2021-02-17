package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import io.vertx.reactivex.core.Vertx;

import java.util.Set;

/**
 * Builder class to be used when building an instance of S3ClientRx
 *
 * @see S3ClientRxImpl::build
 */
public class S3ClientRxBuilder extends BaseS3ClientBuilder<S3ClientRxBuilder> {
    private static final Set<String> REQUIRED_FIELDS = Sets.newHashSet("policyClientRx", "messageClientRx");

    //fields specific to S3RxClient
    private PolicyClientRx policyClientRx;
    private MessageClientRx messageClientRx;

    public S3ClientRxBuilder(Vertx vertx, ModuleContext moduleContext, DnpHeaderData dnpHeaderData,
                             ContextLogger contextLogger, WvAccessControls wvAccessControls) {
        super(vertx, moduleContext, dnpHeaderData, contextLogger, wvAccessControls);
        this.addRequiredFields(REQUIRED_FIELDS);
    }

    public S3ClientRxBuilder() {
        this.addRequiredFields(REQUIRED_FIELDS);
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

    public S3ClientRxBuilder withMessageClientRx(MessageClientRx messageClientRx) {
        this.messageClientRx = messageClientRx;
        return this;
    }

    //getters
    public PolicyClientRx getPolicyClientRx() {
        return policyClientRx;
    }

    public MessageClientRx getMessageClientRx() {
        return messageClientRx;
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
                + ", messageClientRx=" + this.getMessageClientRx()
                + ", vertx=" + this.getVertx()
                + ", schemaValidator=" + this.getSchemaValidator()
                + ", s3MetricRegistry=" + this.getS3MetricRegistry()
                + ", s3Client=" + this.getS3Client()
                + ", s3AsyncClient=" + this.getS3AsyncClient()
                + ", awsClientConfiguration=" + this.getAwsClientConfiguration()
                + ", moduleContext=" + this.getModuleContext()
                + ", dnpHeaders=" + this.getDnpHeaderData()
                + ", wvAccessControls=" + this.getWvAccessControls()
                + '}';
    }

}