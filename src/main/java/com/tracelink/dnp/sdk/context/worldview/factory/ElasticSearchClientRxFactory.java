package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.AwsClient;
import com.tracelink.dnp.sdk.context.worldview.ElasticSearchClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticSearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;
import software.amazon.awssdk.services.firehose.FirehoseAsyncClient;

public class ElasticSearchClientRxFactory extends ClientFactory {

    private String serviceName = "es";
    private static String aesEndpoint = "https://localhost:9200";

    @Override
    public AwsClient createClient(EventHeaders eventHeaders,
                                  AwsClientConfiguration clientConfig,
                                  ContextLogger contextLogger) {

        Aws4PresignerParams params = Aws4PresignerParams.builder()
                .awsCredentials(clientConfig.getCredentialsProvider().resolveCredentials())
                .signingName(serviceName)
                .signingRegion(clientConfig.getRegion())
                .build();

        Aws4Signer signer = Aws4Signer.create();
        AWSRequestSigningInterceptor interceptor = new AWSRequestSigningInterceptor(signer, params);

        RestClient esRestClient = RestClient.builder(HttpHost.create(aesEndpoint))
                .setHttpClientConfigCallback(callback -> callback.addInterceptorLast(interceptor))
                .build();

        FirehoseAsyncClient firehoseAsyncClient = FirehoseAsyncClient.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .overrideConfiguration(clientConfig.getClientOverrides())
                .region(clientConfig.getRegion())
                .build();

        return new ElasticSearchClientRxImpl(esRestClient, firehoseAsyncClient);
    }

    @Override
    public Class<?> getClientClass() {
        return null;
    }
}
