package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.ElasticsearchClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.ElasticsearchClientImpl;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchIndexUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.wv.utils.schema.SchemaType;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;

import java.util.Collections;

/**
 * Factory class to create non-rx Elasticsearch client
 */
public class ElasticsearchClientFactory extends ClientFactory implements CoreElasticsearchClientFactory {

    public ElasticsearchClientFactory(ContextLogger contextLogger,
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
    public ElasticsearchClient createClient() {

        var coreClients = loadClients(this,
                awsHub,
                contextLogger,
                dnpHeaderData.getDataSpace(),
                awsClientConfiguration,
                Collections.singletonList(
                        RestHighLevelClient.class));

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientImpl.class, moduleContext);

        return new ElasticsearchClientImpl(contextLogger,
                dnpHeaderData,
                awsHub.getSchemaValidator(SchemaType.ELASTICSEARCH),
                wvAccessControls,
                (RestHighLevelClient) coreClients.get(RestHighLevelClient.class),
                worldviewMetricRegistry,
                redisClient,
                solutionClient);
    }

}
