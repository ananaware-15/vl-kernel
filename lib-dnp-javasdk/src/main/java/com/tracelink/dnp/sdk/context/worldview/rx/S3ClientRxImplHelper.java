package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.common.util.schema.RftVersionedFileAttachment;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.lang.StringUtils;

import java.util.ArrayList;

import static java.util.Objects.isNull;

/**
 * Helper class for {@link S3ClientRxImpl}
 */
public class S3ClientRxImplHelper {

    private S3ClientRx s3ClientRx;

    /***
     * Constructor for S3ClientRxImplHelper
     * @param s3ClientRx the s3 client rx impl
     */
    public S3ClientRxImplHelper(S3ClientRxImpl s3ClientRx) {
        this.s3ClientRx = s3ClientRx;
    }

    public S3ClientRxImplHelper(S3ClientRx s3ClientRx) {
        this.s3ClientRx = s3ClientRx;
    }

    /**
     * Creates a JSON string for a file attachment after verifying the file exists in S3.
     * Sets the file size using S3 metadata. If MIME type is not provided, the content type from S3 is used.
     *
     * @param fileName        Name of the file.
     * @param fileExtension   File extension (e.g., "txt", "pdf").
     * @param mimeType        Optional MIME type. Uses S3 content type if null or empty.
     * @param s3FileReference Path to the file in S3.
     * @param s3TypeEnum      Type of S3 bucket.
     * @return Single emitting the JSON string of the file attachment.
     */
    public Single<String> buildFileAttachmentJson(String fileName,
                                                         String fileExtension,
                                                         String mimeType,
                                                         String s3FileReference,
                                                         S3TypeEnum s3TypeEnum) {
        return buildFileAttachmentJson(fileName, fileExtension, mimeType,s3FileReference,0,0L,
                null, s3TypeEnum, false);

    }

    /**
     * Creates a JSON string for a file attachment after verifying the file exists in S3.
     * Sets the file size using S3 metadata. If MIME type is not provided, the content type from S3 is used.
     *
     * @param fileName        Name of the file.
     * @param fileExtension   File extension (e.g., "txt", "pdf").
     * @param mimeType        Optional MIME type. Uses S3 content type if null or empty.
     * @param s3FileReference Path to the file in S3.
     * @param version           The version number of the file.
     * @param uploadedDateTime  The timestamp (in milliseconds since epoch) when the file was uploaded.
     * @param uploadedByUser    The identifier (e.g.,user email) of the user who uploaded the file.
     * @param s3TypeEnum      Type of S3 bucket.
     * @param isTLS3           flag for is it is a TLS3 request
     * @return Single emitting the JSON string of the file attachment.
     */
    public Single<String> buildFileAttachmentJson(String fileName,
                                                  String fileExtension,
                                                  String mimeType,
                                                  String s3FileReference,
                                                  int version,
                                                  long uploadedDateTime,
                                                  String uploadedByUser,
                                                  S3TypeEnum s3TypeEnum,
                                                  boolean isTLS3) {
        if (isTLS3 && StringUtils.isEmpty(uploadedByUser)) {
            return Single.error(new BadRequestException("uploadedByUser cannot be null"));
        }

        return s3ClientRx.headObject(s3TypeEnum, s3FileReference)
                .switchIfEmpty(Maybe.error(new BadRequestException("File Attachment not found for: "
                        + s3FileReference)))
                .flatMapSingle(headObjectResponse -> {
                    // Create the correct attachment type based on isTLS3
                    RftFileAttachment fileAttachment;
                    if (isTLS3) {
                        RftVersionedFileAttachment versionedAttachment = new RftVersionedFileAttachment();
                        versionedAttachment.setVersion(version);
                        versionedAttachment.setUploadedDateTime(uploadedDateTime);
                        versionedAttachment.setUploadedByUser(uploadedByUser);
                        versionedAttachment.setPriorVersions(new ArrayList<>());

                        fileAttachment = versionedAttachment;
                    } else {
                        fileAttachment = new RftFileAttachment();
                    }

                    fileAttachment.setFileName(fileName);

                    // Resolve file extension from parameter or file name
                    String resolvedExtension = (fileExtension != null) ? fileExtension : "";
                    if (resolvedExtension.isEmpty() && fileName != null) {
                        int lastDotIndex = fileName.lastIndexOf('.');
                        if (lastDotIndex != -1 && lastDotIndex < fileName.length() - 1) {
                            resolvedExtension = fileName.substring(lastDotIndex + 1);
                        }
                    }
                    fileAttachment.setFileExtension(resolvedExtension);

                    fileAttachment.setS3FileReference(s3FileReference);
                    fileAttachment.setFileStatus(FileStatus.UPLOADED);
                    fileAttachment.setFileSize(headObjectResponse.contentLength());

                    // Resolve MIME type from parameter or S3 metadata
                    String resolvedMimeType = (mimeType == null || mimeType.trim().isEmpty())
                            ? headObjectResponse.contentType()
                            : mimeType;
                    fileAttachment.setMimeType(resolvedMimeType);
                    return Single.fromCallable(() -> S3Utils.getStringifiedJson(fileAttachment));
                });
    }
}
