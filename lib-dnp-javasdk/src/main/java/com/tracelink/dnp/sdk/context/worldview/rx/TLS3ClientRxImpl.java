package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;

import java.util.List;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;

/**
 * This class is a implementation of TLS3ClientRx interface
 */
public class TLS3ClientRxImpl implements TLS3ClientRx {
    ElasticsearchClientRx elasticsearchClientRx;
    S3ClientRx s3ClientRx;
    ContextLogger contextLogger;

    /**
     * Construct object for TLS3ClientRxImpl
     * @param elasticsearchClientRx elasticsearchClientRx
     * @param s3ClientRx s3ClientRx
     * @param contextLogger contextLogger
     */
    public TLS3ClientRxImpl(ElasticsearchClientRx elasticsearchClientRx,
                            S3ClientRx s3ClientRx,
                            ContextLogger contextLogger) {
        this.elasticsearchClientRx = elasticsearchClientRx;
        this.s3ClientRx = s3ClientRx;
        this.contextLogger = contextLogger;
    }

    @Override
    public Single<WriteResult> upsert(S3TypeEnum s3TypeEnum,
                                      ESIndexTypeEnum esIndexTypeEnum,
                                      String keyRelative,
                                      JsonObject jsonObject,
                                      S3Options s3Options) {
        S3Utils.generateDefaultIdIfIdNotPresent(jsonObject, s3TypeEnum, keyRelative);
        String id = jsonObject.getString(ID);
        contextLogger.info("Upsert request paylaod before: {}", jsonObject.toString());
        return s3ClientRx.upsertModeledObject(s3TypeEnum, keyRelative, jsonObject, s3Options)
                .map(putObjectResponse -> new WriteResult(List.of(new WriteResultEntry(id))))
                .flatMap(res -> {
                    String schemaId = jsonObject.getString("schemaId");
                    jsonObject.put(schemaId, jsonObject.getValue("data"));
                    jsonObject.remove("data");
                    contextLogger.info("Upsert request paylaod after inserting into s3: {}", jsonObject.toString());
                    elasticsearchClientRx.index(esIndexTypeEnum, List.of(jsonObject.toString()), ESApiVersionEnum.V1)
                            .doOnError(err -> contextLogger.error("Indexing failed for upsert request payload: {}",
                                    jsonObject.toString()))
                            .subscribe();
                    return Single.just(res);
                });
    }
}
