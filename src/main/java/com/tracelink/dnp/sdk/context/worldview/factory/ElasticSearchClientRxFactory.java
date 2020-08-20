package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.wv.utils.schema.SchemaValidator;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;

import java.util.HashMap;
import java.util.Map;

/**
 * Factory class to create rx Elasticsearch client
 */
public class ElasticSearchClientRxFactory extends ClientFactory {

    private final String SERVICE_NAME = "es";
    private static final String DEFAULT_ES_ENDPOINT = "https://general-worldview-es/";

    @Override
    public ElasticSearchClient createClient(EventHeaders eventHeaders,
                                            AwsClientConfiguration clientConfig,
                                            SchemaValidator schemaValidator,
                                            ContextLogger contextLogger) {

        Aws4PresignerParams params = Aws4PresignerParams.builder()
                .awsCredentials(clientConfig.getCredentialsProvider().resolveCredentials())
                .signingName(SERVICE_NAME)
                .signingRegion(clientConfig.getRegion())
                .build();

        Aws4Signer signer = Aws4Signer.create();
        AWSRequestSigningInterceptor interceptor = new AWSRequestSigningInterceptor(signer, params);

        String esEndpoint = DEFAULT_ES_ENDPOINT;
        if (clientConfig.getElasticsearchConfiguration() != null &&
                StringUtils.isNotEmpty(clientConfig.getElasticsearchConfiguration().getVpcEndpoint())) {
            contextLogger.info(String.format("es endpoint configured to %s", clientConfig.getElasticsearchConfiguration().getVpcEndpoint()));
            esEndpoint = clientConfig.getElasticsearchConfiguration().getVpcEndpoint();
        }
        RestHighLevelClient esRestHighLevelClient = new RestHighLevelClient(RestClient.builder(
                HttpHost.create(esEndpoint))
                .setHttpClientConfigCallback(callback -> callback.addInterceptorLast(interceptor)));

        //TODO: determine method to inject schemaValidator into the client.
        return new ElasticSearchClientRxImpl(eventHeaders, schemaValidator, esRestHighLevelClient);
    }

    @Override
    public Class<?> getClientClass() {
        return null;
    }
}
