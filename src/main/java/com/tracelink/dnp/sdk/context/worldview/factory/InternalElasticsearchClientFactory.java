package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import io.vertx.reactivex.core.Vertx;
import org.elasticsearch.client.RestHighLevelClient;

import java.util.Collections;

public class InternalElasticsearchClientFactory implements CoreElasticsearchClientFactory {

    private final ContextLogger contextLogger;
    private final AwsHub awsHub;
    private final AwsClientConfiguration awsClientConfiguration;
    private static final String DEFAULT_DATASPACE = "default";

    /**
     * Constructor
     *
     * @param contextLogger contextLogger
     * @param moduleContext The module context
     * @param vertx            Vertx instance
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
    public RestHighLevelClient getClient() {
        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                DEFAULT_DATASPACE,
                awsClientConfiguration,
                Collections.singletonList(RestHighLevelClient.class));

        return (RestHighLevelClient) coreClients.get(RestHighLevelClient.class);
    }
}
