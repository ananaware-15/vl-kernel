package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchClientImpl;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.apache.http.HttpHost;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;

import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

/**
 * Factory class to create non-rx Elasticsearch client
 */
public class ElasticSearchClientFactory extends ClientFactory {

    public ElasticSearchClientFactory(ContextLogger contextLogger,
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
    public ElasticSearchClient createClient() {

        loadClients();
        return new ElasticSearchClientImpl(contextLogger,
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

            contextLogger.info("es endpoint configured to {}", esEndpoint);
            RestHighLevelClient restHighLevelClient = new RestHighLevelClient(
                    RestClient.builder(HttpHost.create(esEndpoint))
                            .setHttpClientConfigCallback(hacb -> hacb.addInterceptorLast(interceptor)));

            vertx.rxExecuteBlocking(promise ->
                    Try.of(() -> loadElasticsearchMapping(restHighLevelClient).blockingGet())
                            .onSuccess((Consumer<List<AcknowledgedResponse>>) promise::complete)
                            .onFailure(promise::fail));
            return clientClass.cast(restHighLevelClient);
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }



}
