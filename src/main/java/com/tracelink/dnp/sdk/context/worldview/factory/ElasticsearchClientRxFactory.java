package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.wv.utils.schema.SchemaType;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;

import java.util.Arrays;

/**
 * Factory class to create rx Elasticsearch client
 */
public class ElasticsearchClientRxFactory extends ClientFactory implements CoreElasticsearchClientFactory {

    /**
     * Constructor
     *
     * @param contextLogger    logger
     * @param dnpHeaderData    header data
     * @param moduleContext    The module context
     * @param vertx            Vertx instance
     * @param wvAccessControls access control wrapper object
     * @param redisClient      redisClient instance
     * @param solutionClient   solutionClient instance
     */
    public ElasticsearchClientRxFactory(ContextLogger contextLogger,
                                        DnpHeaderData dnpHeaderData,
                                        ModuleContext moduleContext,
                                        Vertx vertx,
                                        WvAccessControls wvAccessControls,
                                        RedisClient redisClient,
                                        SolutionClient solutionClient) {
        super(contextLogger, dnpHeaderData, moduleContext, vertx, wvAccessControls, redisClient, solutionClient);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ElasticsearchClientRx createClient() {

        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                dnpHeaderData.getDataSpace(),
                awsClientConfiguration,
                Arrays.asList(
                        org.elasticsearch.client.RestHighLevelClient.class,
                        RestHighLevelClient.class));

        var restHighLevelClient = (org.elasticsearch.client.RestHighLevelClient) coreClients
                .get(org.elasticsearch.client.RestHighLevelClient.class);
        var reactiveRestHighLevelClient = (RestHighLevelClient) coreClients.get(RestHighLevelClient.class);

        bootstrapElasticsearchIndex(restHighLevelClient);

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientRxImpl.class, moduleContext);

        return new ElasticsearchClientRxImpl(contextLogger,
                dnpHeaderData,
                awsHub.getSchemaValidator(SchemaType.ELASTICSEARCH),
                wvAccessControls,
                reactiveRestHighLevelClient,
                restHighLevelClient,
                worldviewMetricRegistry,
                redisClient,
                solutionClient);
    }

}
