package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxImpl;
import com.tracelink.wv.utils.common.schema.SchemaType;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

/**
 * This is a factory class to contruct a TLS3ClientRx object
 */
public class TLS3ClientRxFactory extends ClientFactory implements S3CoreClientFactory {
    ElasticsearchClientRx elasticsearchClientRx;
    S3ClientRx s3ClientRx;
    ContextLogger contextLogger;
    TLS3ClientRxBuilder tls3ClientRxBuilder;

    /**
     * Constructor to make TLS3ClientRxFactory object
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param s3ClientRx s3ClientRx
     * @param contextLogger contextLogger
     * @param tls3ClientRxBuilder builder used for constructing the client
     */
    public TLS3ClientRxFactory(ElasticsearchClientRx elasticsearchClientRx,
                               S3ClientRx s3ClientRx,
                               ContextLogger contextLogger,
                               TLS3ClientRxBuilder tls3ClientRxBuilder) {
        super(tls3ClientRxBuilder);
        this.elasticsearchClientRx = elasticsearchClientRx;
        this.s3ClientRx = s3ClientRx;
        this.contextLogger = contextLogger;
        this.tls3ClientRxBuilder = tls3ClientRxBuilder;
    }

    /**
     * Constructs TLS3ClientRx object
     * @return TLS3ClientRx object
     */
    public TLS3ClientRx createClient() {
        // init s3 metric registry
        WorldviewMetricRegistry worldviewMetricRegistry =
                new WorldviewMetricRegistry(TLS3ClientRxImpl.class, tls3ClientRxBuilder.getModuleContext());

        S3Client awsS3Client = SYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3Client);
        S3AsyncClient awsS3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration,
                this::createS3AsyncClient);

        return tls3ClientRxBuilder.withWorldviewMetricRegistry(worldviewMetricRegistry)
                .withSchemaValidator(this.awsHub.getSchemaValidator(SchemaType.S3))
                .withAwsClientConfiguration(this.awsClientConfiguration)
                .withS3Client(awsS3Client)
                .withS3AsyncClient(awsS3AsyncClient)
                .withS3RxClient(s3ClientRx)
                .withElasticsearchRxClient(elasticsearchClientRx)
                .build();
    }
}
