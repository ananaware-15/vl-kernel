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
import org.elasticsearch.action.DocWriteRequest;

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
        contextLogger.debug("Upsert request paylaod: {}", jsonObject.toString());
        S3ClientRxImpl s3ClientRxImpl = getS3ClientRxImplInstance(s3ClientRx);
        return s3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                        elasticsearchClientRx, esIndexTypeEnum)
                .map(putObjectResponse -> new WriteResult(List.of(new WriteResultEntry(id, putObjectResponse.eTag(),
                        putObjectResponse.versionId()))))
                .flatMap(Single::just);
    }

    static ElasticsearchClientRxImpl getElasticsearchClientRxImplInstance(ElasticsearchClientRx
                                                                                  elasticsearchClientRx) {
        ElasticsearchClientRxImpl elasticsearchClientRxImpl;
        if (elasticsearchClientRx instanceof ElasticsearchClientRx) {
            elasticsearchClientRxImpl = (ElasticsearchClientRxImpl) elasticsearchClientRx;
        } else {
            elasticsearchClientRxImpl = null;
            throw new IllegalStateException("The Elasticsearch Client Impl needs to be passed in "
                    + "order to index the data into opensearch");
        }
        return elasticsearchClientRxImpl;
    }

    private static S3ClientRxImpl getS3ClientRxImplInstance(S3ClientRx s3ClientRx) {
        S3ClientRxImpl s3ClientRxImpl;
        if (s3ClientRx instanceof S3ClientRxImpl) {
            s3ClientRxImpl = (S3ClientRxImpl) s3ClientRx;
        } else {
            s3ClientRxImpl = null;
            throw new IllegalStateException("The S3 Client Impl needs to be passed in "
                    + "order for file attachments to be processed");
        }
        return s3ClientRxImpl;
    }
}
