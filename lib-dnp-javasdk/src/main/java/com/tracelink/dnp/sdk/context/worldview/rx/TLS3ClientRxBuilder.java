package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import io.vertx.reactivex.core.Vertx;

import java.util.Set;

public class TLS3ClientRxBuilder extends BaseS3ClientBuilder<TLS3ClientRxBuilder> {
    private static final Set<String> REQUIRED_FIELDS = Sets.newHashSet("policyClientRx");

    //fields specific to S3RxClient
    private PolicyClientRx policyClientRx;
    private EventClientRx eventClientRx;
    private MessageClientRx messageClientRx;
    private S3ClientRxCacheAdapter cacheAdapter;
    private DnpContextRx dnpContextRx;
    private S3ClientOwner s3ClientOwner;
    private S3ClientRx s3ClientRx;
    private ElasticsearchClientRx elasticsearchClientRx;

    public TLS3ClientRxBuilder(Vertx vertx, ModuleContext moduleContext, DnpHeaderData dnpHeaderData,
                             ContextLogger contextLogger, WvAccessControls wvAccessControls) {
        super(vertx, moduleContext, dnpHeaderData, contextLogger, wvAccessControls);
        this.addRequiredFields(REQUIRED_FIELDS);
    }

    public TLS3ClientRxBuilder() {
        this.addRequiredFields(REQUIRED_FIELDS);
    }

    /**
     * Set the policyClientRx to use on this builder
     *
     * @param policyClientRx the policy client to use
     * @return TLS3ClientRxBuilder
     */
    public TLS3ClientRxBuilder withPolicyClientRx(PolicyClientRx policyClientRx) {
        this.policyClientRx = policyClientRx;
        return this;
    }

    public TLS3ClientRxBuilder withS3ClientOwner(S3ClientOwner s3ClientOwner) {
        this.s3ClientOwner = s3ClientOwner;
        return this;
    }

    public TLS3ClientRxBuilder withS3ClientRx(S3ClientRx s3ClientRx) {
        this.s3ClientRx = s3ClientRx;
        return this;
    }

    public TLS3ClientRxBuilder withElasticsearchClientRx(ElasticsearchClientRx elasticsearchClientRx) {
        this.elasticsearchClientRx = elasticsearchClientRx;
        return this;
    }

    public TLS3ClientRxBuilder withMessageClientRx(MessageClientRx messageClientRx) {
        this.messageClientRx = messageClientRx;
        return this;
    }

    public TLS3ClientRxBuilder withCacheAdapter(S3ClientRxCacheAdapter cacheAdapter) {
        this.cacheAdapter = cacheAdapter;
        return this;
    }

    public TLS3ClientRxBuilder withDnpContextRx(DnpContextRx dnpContextRx) {
        this.dnpContextRx = dnpContextRx;
        return this;
    }

    //getters
    public PolicyClientRx getPolicyClientRx() {
        return policyClientRx;
    }

    public S3ClientOwner getS3ClientOwnerRx() {
        return s3ClientOwner;
    }

    /**
     * Set the eventClientRx
     *
     * @param eventClientRx eventClientRx
     * @return S3ClientRxBuilder
     */
    public TLS3ClientRxBuilder withEventClientRx(EventClientRx eventClientRx) {
        this.eventClientRx = eventClientRx;
        return this;
    }

    public EventClientRx getEventClientRx() {
        return eventClientRx;
    }

    public MessageClientRx getMessageClientRx() {
        return messageClientRx;
    }

    public S3ClientRxCacheAdapter getCacheAdapter() {
        return cacheAdapter;
    }

    public DnpContextRx getDnpContextRx() {
        return dnpContextRx;
    }

    public S3ClientRx getS3ClientRx() {
        return s3ClientRx;
    }

    public ElasticsearchClientRx getElasticsearchClientRx() {
        return elasticsearchClientRx;
    }

    /**
     *  * Builds an TLS3ClientRx instance by passing this builder object to the
     *      * TLS3ClientRxImpl.build method.
     * @return tls3ClientRx
     */
    @Override
    public TLS3ClientRx build() {
        return TLS3ClientRxImpl.build(this);
    }

    /**
     * Builds an S3ClientRx instance by passing this builder object to the
     * S3ClientRxImpl.build method.
     *
     * @return S3ClientRx
     */
    public TLS3ClientRx buildNoPolicyClient() {
        return TLS3ClientRxImpl.buildNoPolicyClient(this);
    }

    @Override
    public String toString() {
        return "TLS3ClientRxBuilder{"
                + " contextLogger=" + this.getContextLogger()
                + ", policyClientRx=" + this.getPolicyClientRx()
                + ", solutionClient=" + this.getSolutionClient()
                + ", redisClient=" + this.getRedisClient()
                + ", eventClientRx=" + this.getEventClientRx()
                + ", messageClientRx=" + this.getMessageClientRx()
                + ", vertx=" + this.getVertx()
                + ", clientSchemaManager=" + this.getClientSchemaManager()
                + ", worldviewMetricRegistry=" + this.getWorldviewMetricRegistry()
                + ", s3Client=" + this.getS3Client()
                + ", s3AsyncClient=" + this.getS3AsyncClient()
                + ", awsClientConfiguration=" + this.getAwsClientConfiguration()
                + ", moduleContext=" + this.getModuleContext()
                + ", dnpHeaders=" + this.getDnpHeaderData()
                + ", wvAccessControls=" + this.getWvAccessControls()
                + ", wvFactGenerationConfig=" + this.getWvFactGenerationConfig()
                + ", cacheAdapter=" + this.getCacheAdapter()
                + ", dnpContextRx=" + this.getDnpContextRx()
                + '}';
    }
}
