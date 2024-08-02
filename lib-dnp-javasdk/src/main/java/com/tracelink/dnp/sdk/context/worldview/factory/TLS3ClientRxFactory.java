package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.sdk.context.worldview.rx.TLS3ClientRxImpl;

/**
 * This is a factory class to contruct a TLS3ClientRx object
 */
public class TLS3ClientRxFactory {
    ElasticsearchClientRx elasticsearchClientRx;
    S3ClientRx s3ClientRx;
    ContextLogger contextLogger;

    /**
     * Constructor to make TLS3ClientRxFactory object
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param s3ClientRx s3ClientRx
     * @param contextLogger contextLogger
     */
    public TLS3ClientRxFactory(ElasticsearchClientRx elasticsearchClientRx,
                               S3ClientRx s3ClientRx,
                               ContextLogger contextLogger) {
        this.elasticsearchClientRx = elasticsearchClientRx;
        this.s3ClientRx = s3ClientRx;
        this.contextLogger = contextLogger;
    }

    /**
     * Constructs TLS3ClientRx object
     * @return TLS3ClientRx object
     */
    public TLS3ClientRx createClient() {
        return new TLS3ClientRxImpl(elasticsearchClientRx, s3ClientRx, contextLogger);
    }
}
