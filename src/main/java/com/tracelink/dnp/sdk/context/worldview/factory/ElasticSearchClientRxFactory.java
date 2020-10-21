package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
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
                                        DnpHeaderData dnpHeaderData,
                                        ModuleContext moduleContext,
                                        Vertx vertx) {
        super(contextLogger, dnpHeaderData, moduleContext, vertx);
        super.clientClasses = Collections.singletonList(RestHighLevelClient.class);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public ElasticSearchClientRx createClient() {

        loadClients(contextLogger, dnpHeaderData.getDataSpace());
        return new ElasticSearchClientRxImpl(contextLogger,
                                             dnpHeaderData,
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

            return clientClass.cast(RestHighLevelClient.create(vertx,
                    RestClient.builder(HttpHost.create(esEndpoint))
                            .setHttpClientConfigCallback(httpAsyncClientBuilder ->
                                    httpAsyncClientBuilder
                                            .addInterceptorLast(interceptor)
                                            .setSSLHostnameVerifier((hostname, sslSession) -> true)
                            )
            ));
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }

}
