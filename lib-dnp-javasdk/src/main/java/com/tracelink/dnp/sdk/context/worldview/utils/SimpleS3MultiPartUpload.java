package com.tracelink.dnp.sdk.context.worldview.utils;

import com.ibm.icu.impl.Pair;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.exceptions.InternalException;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import io.reactivex.Maybe;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.SIZE_5_MB;

/**
 * This is class extends functionality of S3MultipartUpload when we have
 * to iterate inputStream as json to set and get values.
 */
public class SimpleS3MultiPartUpload extends S3MultiPartUpload {

    /**
     * This constructor is used to create an object of SimpleS3MultiPartUpload.
     *
     * @param bucketName    bucketName of S3 location
     * @param objectKey     object key  of S3 location
     * @param metadata      metadata  of S3 location
     * @param s3AsyncClient client to insert into S3
     * @param inputStream   InputStream to be inserted
     * @param contextLogger logger
     */
    public SimpleS3MultiPartUpload(String bucketName, String objectKey,
                                   Map<String, String> metadata, S3AsyncClient s3AsyncClient,
                                   InputStream inputStream, ContextLogger contextLogger) {
        super(bucketName,
                objectKey,
                metadata,
                s3AsyncClient,
                inputStream,
                contextLogger);
    }

    @Override
    public Maybe<PutObjectResponse> execute() {
        return createMultipartUploadResponseSingle.map((multipartUploadResponse) -> {
            uploadId.set(multipartUploadResponse.uploadId());
            transFormUploadResponsesToSingle(uploadInputStreamInParts());
            return super.execute();
        }).flatMapMaybe((putObjectResponseMaybe) -> putObjectResponseMaybe);

    }

    /**
     * Insert inputstream as small parts (data chunks) in S3.
     *
     * @return pair of partnumber and uploadresponse of each part
     */
    private List<CompletableFuture<Pair<Integer, UploadPartResponse>>> uploadInputStreamInParts() {
        List<CompletableFuture<Pair<Integer, UploadPartResponse>>> pairsOfUploadPartResponses = new ArrayList<>();
        try {
            int bytesRead;

            while ((bytesRead = inputStream.read()) != -1) {
                modifiedDataBuffer.write(bytesRead);

                if (modifiedDataBuffer.size() >= SIZE_5_MB) {
                    pairsOfUploadPartResponses.add(super.putS3UploadInPart());
                }

            }

            if (modifiedDataBuffer.size() > 0) {
                pairsOfUploadPartResponses.add(super.putS3UploadInPart());
            }

        } catch (IOException e) {
            contextLogger.error("SimpleS3MultiPartUpload: failed to insert inputstream");
            throw new InternalException("Failed to insert inputstream");
        }

        return pairsOfUploadPartResponses;
    }
}