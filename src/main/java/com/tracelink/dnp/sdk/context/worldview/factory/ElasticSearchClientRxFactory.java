package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;

import java.util.Collections;

/**
 * Factory class to create rx Elasticsearch client
 */
public class ElasticSearchClientRxFactory extends ClientFactory {

    public ElasticSearchClientRxFactory(ContextLogger contextLogger,
                                        EventHeaders eventHeaders,
                                        ModuleContext moduleContext,
                                        Vertx vertx) {
        super(contextLogger, eventHeaders, moduleContext, vertx);
        super.clientClasses = Collections.singletonList(RestHighLevelClient.class);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ElasticSearchClientRx createClient() {

        loadClients(vertx, contextLogger, moduleContext, eventHeaders.dataSpace());
        return new ElasticSearchClientRxImpl(contextLogger,
                eventHeaders,
                awsHub.getSchemaValidator(),
                (RestHighLevelClient) coreClients.get(RestHighLevelClient.class));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public <T> T createCoreClient(Class<T> clientClass) {
        if (clientClass == RestHighLevelClient.class) {
            AWSRequestSigningInterceptor interceptor = getAwsSigningInterceptor();
            String esEndpoint = getElasticsearchEndpoint();

            RestHighLevelClient restHighLevelClientRx = RestHighLevelClient.create(vertx, RestClient.builder(
                    HttpHost.create(esEndpoint))
                    .setHttpClientConfigCallback(callback -> callback.addInterceptorLast(interceptor)));

            org.elasticsearch.client.RestHighLevelClient restHighLevelClient =
                    new org.elasticsearch.client.RestHighLevelClient(
                            RestClient.builder(HttpHost.create(esEndpoint))
                                    .setHttpClientConfigCallback(hacb -> hacb.addInterceptorLast(interceptor)));

            loadElasticsearchMapping(restHighLevelClient);
            return clientClass.cast(restHighLevelClientRx);
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }

}
