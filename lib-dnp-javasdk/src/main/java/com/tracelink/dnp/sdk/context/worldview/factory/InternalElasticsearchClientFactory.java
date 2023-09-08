package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.adminutils.elasticsearch.ElasticsearchRestHighLevelClientFactory;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;

import java.util.Collections;

public class InternalElasticsearchClientFactory implements ElasticsearchCoreClientFactory,
        ElasticsearchRestHighLevelClientFactory {

    private final ContextLogger contextLogger;
    private final AwsHub awsHub;
    private final AwsClientConfiguration awsClientConfiguration;
    private static final String DEFAULT_DATASPACE = "default";

    /**
     * Constructor
     *
     * @param contextLogger contextLogger
     * @param moduleContext The module context
     * @param vertx         Vertx instance
     */
    public InternalElasticsearchClientFactory(ContextLogger contextLogger,
                                              Vertx vertx,
                                              ModuleContext moduleContext) {
        this.contextLogger = contextLogger;
        this.awsHub = AwsHub.getInstance(vertx, moduleContext, contextLogger);
        this.awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
    }

    /**
     * @return RestHighLevelClient
     */
    public org.elasticsearch.client.RestHighLevelClient getClient() {
        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                DEFAULT_DATASPACE,
                awsClientConfiguration,
                Collections.singletonList(org.elasticsearch.client.RestHighLevelClient.class));

        return (org.elasticsearch.client.RestHighLevelClient)
                coreClients.get(org.elasticsearch.client.RestHighLevelClient.class);
    }

    /**
     * @return RestHighLevelClient
     */
    public RestHighLevelClient getRxClient() {
        contextLogger.debug("getRxClient request is being processed");
        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                DEFAULT_DATASPACE,
                awsClientConfiguration,
                Collections.singletonList(RestHighLevelClient.class));
        contextLogger.debug("getRxClient client:{} ", coreClients.get(RestHighLevelClient.class).hashCode());

        return (RestHighLevelClient) coreClients.get(RestHighLevelClient.class);
    }

    @Override
    public RestHighLevelClient getRxClient(boolean createNewClient) {
        contextLogger.debug("getRxClient with createNewClient request is being processed. "
                + "createNewClient : {}", createNewClient);
        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                DEFAULT_DATASPACE,
                awsClientConfiguration,
                Collections.singletonList(RestHighLevelClient.class),
                createNewClient);
        contextLogger.debug("getRxClient client:{} ", coreClients.get(RestHighLevelClient.class).hashCode());

        return (RestHighLevelClient) coreClients.get(RestHighLevelClient.class);
    }
}
