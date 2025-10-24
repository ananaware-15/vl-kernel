package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.BaseWorldviewClient;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;

import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

/**
 * This is class is used to create a multipart upload in S3
 */
public class S3MultiPartUpload {

    protected String bucketName;
    protected String objectKey;
    protected Map<String, String> metadata;
    protected S3AsyncClient s3AsyncClient;
    protected List<CompletedPart> completedParts;
    protected AtomicReference<String> uploadId;
    protected int[] partNumber;
    protected InputStream inputStream;
    protected ContextLogger contextLogger;
    protected ByteArrayOutputStream modifiedDataBuffer;
    protected Single<CreateMultipartUploadResponse> createMultipartUploadResponseSingle;
    protected Single<List<Pair<Integer, UploadPartResponse>>> singleUploadResponses;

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
    protected S3MultiPartUpload(String bucketName, String objectKey, Map<String, String> metadata,
                                S3AsyncClient s3AsyncClient, InputStream inputStream,
                                ContextLogger contextLogger) {
        this.bucketName = bucketName;
        this.objectKey = objectKey;
        this.metadata = metadata;
        this.s3AsyncClient = s3AsyncClient;
        this.completedParts = new ArrayList<>();
        this.uploadId = new AtomicReference<>("");
        this.partNumber = new int[]{1};
        this.inputStream = inputStream;
        this.contextLogger = contextLogger;
        this.modifiedDataBuffer = new ByteArrayOutputStream();
        this.singleUploadResponses = Single.never();
        var initiateRequest = CreateMultipartUploadRequest
                .builder()
                .bucket(bucketName)
                .key(objectKey)
                .build();

        var completableFuturePutObjectResponse = s3AsyncClient
                .createMultipartUpload(initiateRequest);
        this.createMultipartUploadResponseSingle = ScheduledRxUtils
                .singleFromFuture(completableFuturePutObjectResponse);
    }

    /**
     * Executes multi-part upload
     *
     * @return PutObjectResponse
     */
    protected Maybe<PutObjectResponse> execute() {
        return this.singleUploadResponses
                .flatMap(uploadPartResponses -> {
                    Collections.sort(uploadPartResponses, Comparator.comparingInt(Pair::getLeft));
                    for (int i = 0; i < uploadPartResponses.size(); i++) {
                        UploadPartResponse uploadPartResponse = uploadPartResponses.get(i).getRight();
                        var partNumber = uploadPartResponses.get(i).getLeft();
                        var completedPart = CompletedPart.builder()
                                .partNumber(partNumber)
                                .eTag(uploadPartResponse.eTag())
                                .build();
                        completedParts.add(completedPart);
                    }

                    var completedMultipartUpload = CompletedMultipartUpload
                            .builder()
                            .parts(completedParts)
                            .build();

                    var completeMultipartUploadRequest = CompleteMultipartUploadRequest
                            .builder()
                            .bucket(bucketName)
                            .key(objectKey)
                            .uploadId(uploadId.get())
                            .multipartUpload(completedMultipartUpload)
                            .build();
                    var completeMultipartUploadResponse = s3AsyncClient
                            .completeMultipartUpload(completeMultipartUploadRequest);
                    return ScheduledRxUtils.singleFromFuture(completeMultipartUploadResponse);

                }).flatMap(completeMultipartUploadResponse -> {
                    contextLogger.debug("S3MultiPartUpload: completeMultipartUploadResponse {}",
                            completeMultipartUploadResponse);

                    var putObjectResponse = PutObjectResponse
                            .builder()
                            .eTag(completeMultipartUploadResponse.eTag())
                            .serverSideEncryption(
                                    completeMultipartUploadResponse
                                            .serverSideEncryption())
                            .versionId(completeMultipartUploadResponse
                                    .versionId())
                            .bucketKeyEnabled(
                                    completeMultipartUploadResponse
                                            .bucketKeyEnabled())
                            .checksumCRC32(completeMultipartUploadResponse
                                    .checksumCRC32())
                            .checksumCRC32C(completeMultipartUploadResponse
                                    .checksumCRC32C())
                            .checksumSHA1(completeMultipartUploadResponse
                                    .checksumSHA1())
                            .checksumSHA256(completeMultipartUploadResponse
                                    .checksumSHA256())
                            .expiration(completeMultipartUploadResponse
                                    .expiration())
                            .requestCharged(completeMultipartUploadResponse
                                    .requestCharged())
                            .ssekmsKeyId(completeMultipartUploadResponse
                                    .ssekmsKeyId())
                            .build();

                    var copyObjectRequest = CopyObjectRequest
                            .builder()
                            .copySource(bucketName + "/" + objectKey)
                            .destinationBucket(bucketName)
                            .destinationKey(objectKey)
                            .metadata(Utils.convertMetadataKeysToSnakeCase(metadata))
                            .metadataDirective(MetadataDirective.REPLACE)
                            .build();

                    var putObjectResponseCompletableFuture = s3AsyncClient
                            .copyObject(copyObjectRequest)
                            .thenApply((response) -> {
                                contextLogger.debug("S3MultiPartUpload: inserted metadata in S3 {}",
                                        metadata);
                                return putObjectResponse;
                            });
                    return ScheduledRxUtils.singleFromFuture(putObjectResponseCompletableFuture);
                }).toMaybe();
    }

    /**
     * Upload S3 data in parts.
     *
     * @return pair of partnumber and uploadPartResponse
     */
    protected CompletableFuture<Pair<Integer, UploadPartResponse>> putS3UploadInPart() {
        var uploadRequest = UploadPartRequest.builder()
                .bucket(bucketName)
                .key(objectKey)
                .uploadId(uploadId.get())
                .partNumber(partNumber[0])
                .build();
        int tempPartNumber = partNumber[0];
        var uploadPartResponsePair = s3AsyncClient.uploadPart(uploadRequest,
                AsyncRequestBody.fromBytes(modifiedDataBuffer.toByteArray()))
                .thenApplyAsync((uploadPartResponse -> Pair
                        .of(tempPartNumber, uploadPartResponse)));
        modifiedDataBuffer.reset();
        partNumber[0] = partNumber[0] + 1;
        return uploadPartResponsePair;
    }

    /**
     * Transform list of CompletableFuture part-number and upload response to single.
     *
     * @param pairsOfUploadPartResponses pair part-number and upload-part response
     */
    protected void transFormUploadResponsesToSingle(
            List<CompletableFuture<Pair<Integer,
                    UploadPartResponse>>> pairsOfUploadPartResponses) {

        var listOfPartnumberAndUploadResponse = pairsOfUploadPartResponses.stream()
                .map(ScheduledRxUtils::singleFromFuture)
                .collect(Collectors.toList());
        this.singleUploadResponses = Observable.fromIterable(listOfPartnumberAndUploadResponse)
                .flatMapSingle(single -> single)
                .toList();

    }

    /**
     * Append schema prefix to metadata hashmap.
     */
    protected void appendSchemaPrefixToMetadata() {
        Map<String, String> copyMetadata = metadata.entrySet().stream()
                .collect(Collectors.toMap(
                        entry -> {
                            String originalKey = entry.getKey();
                            if (!BaseWorldviewClient.INTERNALLY_POPULATED_METADATA_FIELDS
                                    .contains(originalKey)) {
                                return BaseS3Client.SCHEMA_PREFIX + originalKey;
                            } else {
                                return originalKey;
                            }
                        },
                        Map.Entry::getValue
                ));
        metadata.clear();
        metadata.putAll(copyMetadata);
    }

}