package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.wv.utils.schema.SchemaValidator;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchClientImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;
import software.amazon.awssdk.services.firehose.FirehoseClient;

/**
 * Factory class to create non-rx Elasticsearch client
 */
public class ElasticSearchClientFactory extends ClientFactory {

    private final String SERVICE_NAME = "es";

    @Override
    public AwsClient createClient(EventHeaders eventHeaders,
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

        RestClient esRestClient = RestClient.builder(
                HttpHost.create(clientConfig.getElasticsearchConfiguration().getVpcEndpoint()))
                .setHttpClientConfigCallback(callback -> callback.addInterceptorLast(interceptor))
                .build();

        FirehoseClient firehoseClient = FirehoseClient.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .overrideConfiguration(clientConfig.getClientOverrides())
                .region(clientConfig.getRegion())
                .build();

        return new ElasticSearchClientImpl(esRestClient, firehoseClient);
    }

    @Override
    public Class<?> getClientClass() {
        return null;
    }
}
