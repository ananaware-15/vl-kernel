package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.AWSRequestSigningInterceptor;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import io.reactiverse.elasticsearch.client.reactivex.RestHighLevelClient;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.HttpHost;
import org.elasticsearch.client.RestClient;
import software.amazon.awssdk.auth.signer.Aws4Signer;
import software.amazon.awssdk.auth.signer.params.Aws4PresignerParams;

public interface ElasticsearchCoreClientFactory extends CoreClientFactory {

    String ES_SERVICE_NAME = "es";

    /**
     * The default value of esEndpoint for running locally is "disabled"
     * To test with local elasticsearch, in default-s3-config.json
     * set the value of elasticsearchConfiguration.vpcEndpoint to "http://localhost:9200"
     *
     * @param awsClientConfiguration AWS Client configuration object
     * @return elasticsearch endpoint URL
     */
    static String getElasticsearchEndpoint(AwsClientConfiguration awsClientConfiguration) {
        String esEndpoint = PropertiesUtils.isLocal() ? "disabled" : DEFAULT_ES_ENDPOINT;
        if (awsClientConfiguration.getElasticsearchConfiguration() != null
                && StringUtils.isNotEmpty(awsClientConfiguration.getElasticsearchConfiguration().getVpcEndpoint())) {
            esEndpoint = awsClientConfiguration.getElasticsearchConfiguration().getVpcEndpoint();
        }
        return esEndpoint;
    }

    /**
     *
     * @param awsClientConfiguration AWS Client configuration object
     * @return AWSRequestSigningInterceptor
     */
    default AWSRequestSigningInterceptor getAwsSigningInterceptor(AwsClientConfiguration awsClientConfiguration) {
        Aws4PresignerParams params = Aws4PresignerParams.builder()
                .awsCredentials(awsClientConfiguration.getCredentialsProvider().resolveCredentials())
                .signingName(ES_SERVICE_NAME)
                .signingRegion(awsClientConfiguration.getRegion())
                .build();

        Aws4Signer signer = Aws4Signer.create();

        return new AWSRequestSigningInterceptor(signer, params);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    default <T> T createCoreClient(Class<T> clientClass, Vertx vertx, AwsClientConfiguration awsClientConfiguration) {
        if (clientClass == RestHighLevelClient.class) {
            AWSRequestSigningInterceptor interceptor = getAwsSigningInterceptor(awsClientConfiguration);
            String esEndpoint = ElasticsearchCoreClientFactory.getElasticsearchEndpoint(awsClientConfiguration);

            return clientClass.cast(RestHighLevelClient.create(vertx,
                    RestClient.builder(HttpHost.create(esEndpoint))
                            .setRequestConfigCallback(requestConfigCallbackBuilder ->
                                    requestConfigCallbackBuilder
                                            .setSocketTimeout(300000)
                            )
                            .setHttpClientConfigCallback(httpAsyncClientBuilder ->
                                    httpAsyncClientBuilder
                                            .addInterceptorLast(interceptor)
                                            .setSSLHostnameVerifier((hostname, sslSession) -> true)
                            )
            ));
        } else if (clientClass == org.elasticsearch.client.RestHighLevelClient.class) {
            AWSRequestSigningInterceptor interceptor = getAwsSigningInterceptor(awsClientConfiguration);
            String esEndpoint = ElasticsearchCoreClientFactory.getElasticsearchEndpoint(awsClientConfiguration);

            org.elasticsearch.client.RestHighLevelClient restHighLevelClient =
                    new org.elasticsearch.client.RestHighLevelClient(
                            RestClient.builder(HttpHost.create(esEndpoint))
                                    .setRequestConfigCallback(requestConfigCallbackBuilder ->
                                            requestConfigCallbackBuilder
                                                    .setSocketTimeout(300000)
                                    )
                                    .setHttpClientConfigCallback(httpAsyncClientBuilder ->
                                            httpAsyncClientBuilder
                                                    .addInterceptorLast(interceptor)
                                                    .setSSLHostnameVerifier((hostname, sslSession) -> true)
                                    )
                    );

            return clientClass.cast(restHighLevelClient);
        } else {
            throw createUnknownClassRuntimeException(clientClass);
        }
    }

}
