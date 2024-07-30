package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLOSClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tlos.TLOSUpsertResponse;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

/**
 * This class is a implementation of TLOSClientRx interface
 */
public class TLOSClientRxImpl implements TLOSClientRx {
    ElasticsearchClientRx elasticsearchClientRx;
    S3ClientRx s3ClientRx;
    ContextLogger contextLogger;

    /**
     * Construct object for TLOSClientRxImpl
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param s3ClientRx s3ClientRx
     * @param contextLogger contextLogger
     */
    public TLOSClientRxImpl(ElasticsearchClientRx elasticsearchClientRx,
                            S3ClientRx s3ClientRx,
                            ContextLogger contextLogger) {
        this.elasticsearchClientRx = elasticsearchClientRx;
        this.s3ClientRx = s3ClientRx;
        this.contextLogger = contextLogger;
    }

    @Override
    public Single<TLOSUpsertResponse> upsert(S3TypeEnum s3TypeEnum,
                                             ESIndexTypeEnum esIndexTypeEnum,
                                             String keyRelative,
                                             JsonObject jsonObject,
                                             S3Options s3Options) {
        //elasticsearchClientRx.index(esIndexTypeEnum, List.of(jsonObject.toString()), ESApiVersionEnum.V1);
        System.out.println(" jsonObject: " + jsonObject.toString());
        return s3ClientRx.upsertModeledObject(s3TypeEnum, keyRelative, jsonObject, s3Options)
                .map(putObjectResponse -> TLOSUpsertResponse
                        .builder()
                        .withPutObjectResponse(putObjectResponse)
                        .withBulkResponse(null)
                        .build()
                );
    }
}
