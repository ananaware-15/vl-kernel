package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.worldview.s3.rftFileAttachment.FileStatus;
import com.tracelink.dnp.api.context.worldview.s3.rftFileAttachment.RftFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import io.reactivex.Maybe;
import io.reactivex.Single;

/**
 * Helper class for {@link S3ClientRxImpl}
 */
public class S3ClientRxImplHelper {

    private S3ClientRxImpl s3ClientRx;

    /***
     * Constructor for S3ClientRxImplHelper
     * @param s3ClientRx the s3 client rx impl
     */
    public S3ClientRxImplHelper(S3ClientRxImpl s3ClientRx) {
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
        return s3ClientRx.headObject(s3TypeEnum, s3FileReference)
                .switchIfEmpty(Maybe.error(new BadRequestException("File Attachment not found for: "
                        + s3FileReference)))
                .flatMapSingle(headObjectResponse -> {
                    RftFileAttachment fileAttachment = new RftFileAttachment();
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

                    return Single.fromCallable(() -> S3Utils.getStringifiedJson(fileAttachment));
                });
    }
}
