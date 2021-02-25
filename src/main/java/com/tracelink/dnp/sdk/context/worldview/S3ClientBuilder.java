package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.PolicyClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import io.vertx.reactivex.core.Vertx;

import java.util.Set;

/**
 * Builder class to be used when building an instance of S3Client
 *
 * @see S3ClientImpl::build
 */
public class S3ClientBuilder extends BaseS3ClientBuilder<S3ClientBuilder> {
    private static final Set<String> REQUIRED_FIELDS = Sets.newHashSet("policyClient");


    //fields specific to S3Client
    private PolicyClient policyClient;
    private MessageClient messageClient;
    private SolutionClient solutionClient;
    private EventClient eventClient;

    /**
     * Constructor. Vertx, ModuleContext, Headers, ContextLogger, and WvAccessControls are required
     * to construct a Builder.
     *
     * @param vertx            The vertx instance
     * @param moduleContext    moduleContext instance
     * @param dnpHeaderData    dnpHeaderData
     * @param contextLogger    logger instance
     * @param wvAccessControls the wvAccessControls to use
     */
    public S3ClientBuilder(Vertx vertx, ModuleContext moduleContext, DnpHeaderData dnpHeaderData,
                           ContextLogger contextLogger, WvAccessControls wvAccessControls) {
        super(vertx, moduleContext, dnpHeaderData, contextLogger, wvAccessControls);
        this.addRequiredFields(REQUIRED_FIELDS);
    }

    public S3ClientBuilder() {
        this.addRequiredFields(REQUIRED_FIELDS);
    }

    /**
     * Set the policyClient to use on this builder
     *
     * @param policyClient the policy client to use
     * @return S3ClientBuilder
     */
    public S3ClientBuilder withPolicyClient(PolicyClient policyClient) {
        this.policyClient = policyClient;
        return this;
    }

    public S3ClientBuilder withMessageClient(MessageClient messageClient) {
        this.messageClient = messageClient;
        return this;
    }

    //getters
    public PolicyClient getPolicyClient() {
        return policyClient;
    }

    /**
     * Set the solutionClient
     *
     * @param solutionClient solutionClient
     * @return S3ClientBuilder
     */
    public S3ClientBuilder withSolutionClient(SolutionClient solutionClient) {
        this.solutionClient = solutionClient;
        return this;
    }

    public SolutionClient getSolutionClient() {
        return solutionClient;
    }

    /**
     * Set the eventClient
     *
     * @param eventClient eventClient
     * @return S3ClientBuilder
     */
    public S3ClientBuilder withEventClient(EventClient eventClient) {
        this.eventClient = eventClient;
        return this;
    }

    public EventClient getEventClient() {
        return eventClient;
    }

    public MessageClient getMessageClient() {
        return messageClient;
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
                + ", messageClient=" + this.getMessageClient()
                + ", solutionClient=" + this.getSolutionClient()
                + ", eventClient=" + this.getEventClient()
                + ", vertx=" + this.getVertx()
                + ", schemaValidator=" + this.getSchemaValidator()
                + ", worldviewMetricRegistry=" + this.getWorldviewMetricRegistry()
                + ", s3Client=" + this.getS3Client()
                + ", s3AsyncClient=" + this.getS3AsyncClient()
                + ", awsClientConfiguration=" + this.getAwsClientConfiguration()
                + ", moduleContext=" + this.getModuleContext()
                + ", dnpHeaders=" + this.getDnpHeaderData()
                + ", wvAccessControls=" + this.getWvAccessControls()
                + '}';
    }

}