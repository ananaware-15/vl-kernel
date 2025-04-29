package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.rftFileAttachment.FileStatus;
import com.tracelink.dnp.api.context.worldview.s3.rftFileAttachment.RftVersionedFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.elasticsearch.action.DocWriteRequest;

import java.util.ArrayList;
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
        return s3ClientRx.upsertModeledObject(s3TypeEnum, keyRelative, jsonObject, s3Options)
                .map(putObjectResponse -> new WriteResult(List.of(new WriteResultEntry(id, putObjectResponse.eTag(),
                        putObjectResponse.versionId()))))
                .flatMap(res -> {
                    String schemaId = jsonObject.getString("schemaId");
                    jsonObject.put(schemaId, jsonObject.getValue("data"));
                    jsonObject.remove("data");
                    contextLogger.debug("Upsert request paylaod for opensearch: {}", jsonObject.toString());
                    ElasticsearchClientRxImpl elasticsearchClientRxImpl =
                            getElasticsearchClientRxImplInstance(elasticsearchClientRx);
                    return elasticsearchClientRxImpl.indexInternal(esIndexTypeEnum, List.of(jsonObject.toString()),
                                     DocWriteRequest.OpType.INDEX, ESApiVersionEnum.V1,true)
                            .flatMap(indexResponse -> Single.just(res));
                });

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

    @Override
    public Single<String> createVersionedFileAttachmentJson(String fileName,
                                                            String fileExtension,
                                                            String mimeType,
                                                            String s3FileReference,
                                                            int version,
                                                            long uploadedDateTime,
                                                            String uploadedByUser) {
        return buildVersionedFileAttachment(fileName, fileExtension, mimeType, s3FileReference,
                version, uploadedDateTime, uploadedByUser, S3TypeEnum.STATIC);

    }

    private Single<String> buildVersionedFileAttachment(String fileName,
                                                        String fileExtension,
                                                        String mimeType,
                                                        String s3FileReference,
                                                        int version,
                                                        long uploadedDateTime,
                                                        String uploadedByUser,
                                                        S3TypeEnum s3TypeEnum) {
        return s3ClientRx.headObject(s3TypeEnum, s3FileReference)
                .doOnSuccess(obj -> contextLogger.info("S3 headObject success for {}",
                        s3FileReference))
                .doOnComplete(() -> contextLogger.warn("S3 headObject returned empty for {}", s3FileReference))
                .switchIfEmpty(Maybe.error(new BadRequestException("File Attachment not found for: "
                        + s3FileReference)))
                .flatMapSingle(headObjectResponse -> {
                    RftVersionedFileAttachment fileAttachment = new RftVersionedFileAttachment();
                    fileAttachment.setFileName(fileName);

                    String resolvedExtension = "";
                    if (fileExtension != null) {
                        resolvedExtension = fileExtension;
                    } else if (fileName != null) {
                        int lastDotIndex = fileName.lastIndexOf('.');
                        resolvedExtension = (lastDotIndex != -1 && lastDotIndex < fileName.length() - 1)
                                ? fileName.substring(lastDotIndex + 1)
                                : "";
                    }
                    fileAttachment.setFileExtension(resolvedExtension);

                    fileAttachment.setS3FileReference(s3FileReference);
                    fileAttachment.setFileStatus(FileStatus.UPLOADED);
                    fileAttachment.setFileSize(Math.toIntExact(headObjectResponse.contentLength()));

                    String resolvedMimeType = (mimeType == null || mimeType.trim().isEmpty())
                            ? headObjectResponse.contentType()
                            : mimeType;
                    fileAttachment.setMimeType(resolvedMimeType);
                    fileAttachment.setPriorVersions(new ArrayList<>());

                    fileAttachment.setVersion(version);
                    fileAttachment.setUploadedDateTime(uploadedDateTime);
                    fileAttachment.setUploadedByUser(uploadedByUser);
                    fileAttachment.setPriorVersions(new ArrayList<>());

                    return Single.just(S3Utils.getStringifiedJson(fileAttachment));
                }).onErrorResumeNext(err -> {
                    contextLogger.error("Error while creating versionedFileAttachmentjson", err);
                    return Single.error(new BadRequestException("Error while creating versionedFileAttachmentjson",
                            err));
                });
    }
}
