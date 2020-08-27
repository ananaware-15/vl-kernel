package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

import java.util.Arrays;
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
    public <T> T createUnderlyingClient(Class<T> clientClass) {
        if (clientClass == RestHighLevelClient.class) {
            Aws4PresignerParams params = Aws4PresignerParams.builder()
                    .awsCredentials(clientConfig.getCredentialsProvider().resolveCredentials())
                    .signingName(ES_SERVICE_NAME)
                    .signingRegion(clientConfig.getRegion())
                    .build();

            Aws4Signer signer = Aws4Signer.create();
            AWSRequestSigningInterceptor interceptor = new AWSRequestSigningInterceptor(signer, params);

            String esEndpoint = DEFAULT_ES_ENDPOINT;
            if (clientConfig.getElasticsearchConfiguration() != null
                    && StringUtils.isNotEmpty(clientConfig.getElasticsearchConfiguration().getVpcEndpoint())) {
                esEndpoint = clientConfig.getElasticsearchConfiguration().getVpcEndpoint();
            }
            contextLogger.info("es endpoint configured to {}", esEndpoint);
            return clientClass.cast(RestHighLevelClient.create(vertx, RestClient.builder(
                    HttpHost.create(esEndpoint))
                    .setHttpClientConfigCallback(callback -> callback.addInterceptorLast(interceptor))));
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }

}
