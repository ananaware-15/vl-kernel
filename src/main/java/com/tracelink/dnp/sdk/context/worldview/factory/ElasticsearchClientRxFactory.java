package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.ElasticsearchUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.wv.utils.schema.SchemaType;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;

import java.util.Arrays;

/**
 * Factory class to create rx Elasticsearch client
 */
public class ElasticsearchClientRxFactory extends ClientFactory {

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
        super.clientClasses = Arrays.asList(
                org.elasticsearch.client.RestHighLevelClient.class,
                RestHighLevelClient.class);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ElasticsearchClientRx createClient() {

        loadClients(contextLogger, dnpHeaderData.getDataSpace());

        // init metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(ElasticsearchClientRxImpl.class, moduleContext);

        return new ElasticsearchClientRxImpl(contextLogger,
                dnpHeaderData,
                awsHub.getSchemaValidator(SchemaType.ELASTICSEARCH),
                wvAccessControls,
                (RestHighLevelClient) coreClients.get(RestHighLevelClient.class),
                (org.elasticsearch.client.RestHighLevelClient)
                        coreClients.get(org.elasticsearch.client.RestHighLevelClient.class),
                worldviewMetricRegistry,
                redisClient,
                solutionClient);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public <T> T createCoreClient(Class<T> clientClass) {
        if (clientClass == RestHighLevelClient.class) {
            AWSRequestSigningInterceptor interceptor = getAwsSigningInterceptor();
            String esEndpoint = getElasticsearchEndpoint();

            return clientClass.cast(RestHighLevelClient.create(vertx,
                    RestClient.builder(HttpHost.create(esEndpoint))
                            .setHttpClientConfigCallback(httpAsyncClientBuilder ->
                                    httpAsyncClientBuilder
                                            .addInterceptorLast(interceptor)
                                            .setSSLHostnameVerifier((hostname, sslSession) -> true)
                            )
            ));
        } else if (clientClass == org.elasticsearch.client.RestHighLevelClient.class) {
            AWSRequestSigningInterceptor interceptor = getAwsSigningInterceptor();
            String esEndpoint = getElasticsearchEndpoint();

            contextLogger.info("es endpoint configured to {}", esEndpoint);
            org.elasticsearch.client.RestHighLevelClient restHighLevelClient =
                    new org.elasticsearch.client.RestHighLevelClient(
                            RestClient.builder(HttpHost.create(esEndpoint))
                                    .setHttpClientConfigCallback(httpAsyncClientBuilder ->
                                            httpAsyncClientBuilder
                                                    .addInterceptorLast(interceptor)
                                                    .setSSLHostnameVerifier((hostname, sslSession) -> true)
                                    )
                    );

            if (!esEndpoint.equals("disabled")) {
                if (esEndpoint.equals(DEFAULT_ES_ENDPOINT)) {
                    createIndices(restHighLevelClient);
                } else {
                    createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.MUTABLE);
                    createIndexAndAliases(restHighLevelClient, ESIndexTypeEnum.WRITE_ONCE);
                }
                ElasticsearchUtils.loadElasticsearchMapping(restHighLevelClient, vertx, dnpHeaderData.getAppName(),
                        contextLogger);
            }
            return clientClass.cast(restHighLevelClient);
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }

}
