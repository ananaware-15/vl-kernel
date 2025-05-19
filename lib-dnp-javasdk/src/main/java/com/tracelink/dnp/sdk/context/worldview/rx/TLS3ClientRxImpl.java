package com.tracelink.dnp.sdk.context.worldview.rx;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.rftFileAttachment.FileStatus;
import com.tracelink.dnp.api.context.worldview.s3.rftFileAttachment.RftVersionedFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultEntryImpl;
import com.tracelink.dnp.sdk.context.worldview.result.TLS3WriteResultImp;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.elasticsearch.action.DocWriteRequest;

import java.util.ArrayList;
import java.util.List;

import static com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient.ID;
import static java.util.Objects.isNull;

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
        contextLogger.debug("Upsert request payload: {}", jsonObject.toString());
        S3ClientRxImpl s3ClientRxImpl = getS3ClientRxImplInstance(s3ClientRx);
        return s3ClientRxImpl.upsertModeledObjectTLS3(s3TypeEnum, keyRelative, jsonObject, s3Options,
                        elasticsearchClientRx, esIndexTypeEnum)
                .map(putObjectResponse -> new TLS3WriteResultEntryImpl(
                        id, putObjectResponse.eTag(), putObjectResponse.versionId()))
                .map(entry -> new TLS3WriteResultImp(Lists.newArrayList(entry)));
    }

    static S3ClientRxImpl getS3ClientRxImplInstance(S3ClientRx s3ClientRx) {
        S3ClientRxImpl s3ClientRxImpl;
        if (s3ClientRx instanceof S3ClientRxImpl) {
            s3ClientRxImpl = (S3ClientRxImpl) s3ClientRx;
        } else {
            throw new IllegalStateException("The S3 Client Impl needs to be passed in "
                    + "order for file attachments to be processed");
        }
        return s3ClientRxImpl;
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
                    fileAttachment.setFileSize(headObjectResponse.contentLength());

                    String resolvedMimeType = (mimeType == null || mimeType.trim().isEmpty())
                            ? headObjectResponse.contentType()
                            : mimeType;
                    fileAttachment.setMimeType(resolvedMimeType);
                    fileAttachment.setPriorVersions(new ArrayList<>());

                    fileAttachment.setVersion(version);
                    fileAttachment.setUploadedDateTime(uploadedDateTime);
                    if (isNull(uploadedByUser)) {
                        return Single.error(new BadRequestException("uploadedByUser cannot be null"));
                    }
                    fileAttachment.setUploadedByUser(uploadedByUser);
                    fileAttachment.setPriorVersions(new ArrayList<>());

                    return Single.just(S3Utils.getStringifiedJson(fileAttachment));
                });
    }
}
