package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchClientImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.wv.utils.schema.SchemaValidator;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

/**
 * Factory class to create non-rx Elasticsearch client
 */
public class ElasticSearchClientFactory extends ClientFactory {

    @Override
    public ElasticSearchClient createClient(EventHeaders eventHeaders,
                                            AwsClientConfiguration clientConfig,
                                            SchemaValidator schemaValidator,
                                            ContextLogger contextLogger) {

        Aws4PresignerParams params = Aws4PresignerParams.builder()
                .awsCredentials(clientConfig.getCredentialsProvider().resolveCredentials())
                .signingName(ClientFactory.ES_SERVICE_NAME)
                .signingRegion(clientConfig.getRegion())
                .build();

        Aws4Signer signer = Aws4Signer.create();

        AWSRequestSigningInterceptor interceptor = new AWSRequestSigningInterceptor(signer, params);

        RestHighLevelClient restHighLevelClient = new RestHighLevelClient(
                RestClient.builder(
                        HttpHost.create(clientConfig.getElasticsearchConfiguration().getVpcEndpoint()))
                .setHttpClientConfigCallback(hacb -> hacb.addInterceptorLast(interceptor)));

        return new ElasticSearchClientImpl(eventHeaders, schemaValidator, restHighLevelClient);
    }

    @Override
    public Class<?> getClientClass() {
        return null;
    }
}
