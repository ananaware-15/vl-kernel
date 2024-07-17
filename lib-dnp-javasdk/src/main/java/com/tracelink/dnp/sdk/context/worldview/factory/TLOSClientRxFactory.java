package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLOSClientRx;
import com.tracelink.dnp.sdk.context.worldview.rx.TLOSClientRxImpl;

/**
 * This is a factory class to contruct a TLOSClientRx object
 */
public class TLOSClientRxFactory {
    ElasticsearchClientRx elasticsearchClientRx;
    S3ClientRx s3ClientRx;
    ContextLogger contextLogger;

    /**
     * Constructor to make TLOSClientRxFactory object
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param s3ClientRx s3ClientRx
     * @param contextLogger contextLogger
     */
    public TLOSClientRxFactory(ElasticsearchClientRx elasticsearchClientRx,
                               S3ClientRx s3ClientRx,
                               ContextLogger contextLogger) {
        this.elasticsearchClientRx = elasticsearchClientRx;
        this.s3ClientRx = s3ClientRx;
        this.contextLogger = contextLogger;
    }

    /**
     * Constructs TLOSClientRx object
     * @return TLOSClientRx object
     */
    public TLOSClientRx createClient() {
        return new TLOSClientRxImpl(elasticsearchClientRx, s3ClientRx, contextLogger);
    }
}
