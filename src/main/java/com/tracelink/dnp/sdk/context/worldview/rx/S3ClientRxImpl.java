package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.BytesWrapper;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest.Builder;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import static org.apache.commons.lang3.StringUtils.isEmpty;

@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientRxImpl extends BaseS3Client implements S3ClientRx {

    /**
     * Rx Concrete S3Client Constructor
     * @param dataspace DNP dataspace
     * @param application DNP Application
     * @param clientConfig {@link AwsClientConfiguration}
     * @param contextLogger Shared Logger {@link ContextLogger}
     */
    public S3ClientRxImpl(
            String dataspace, String application, AwsClientConfiguration clientConfig, ContextLogger contextLogger) {
        super(dataspace, application, clientConfig, contextLogger);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        return Maybe.just(super.doesObjectExistInternal(s3TypeEnum, keyRelative));
    }

    /**
     * internal implementation CREATE  (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @param inputStream payload
     * @return {@code Maybe<PutObjectResponse>} Maybe.empty() means object doesn't exist
     */
    private Maybe<PutObjectResponse> putObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding, Boolean update) {

        return Try.of(inputStream::available)
                .map(Integer::toUnsignedLong)
                .filter(nothing -> !isEmpty(fullKey))
                .filter(nothing -> !doesObjectExist(bucket, fullKey) || update)
                .map(contentLength -> {
                    Builder builderRequest = PutObjectRequest.builder()
                            .bucket(bucket)
                            .key(fullKey)
                            .contentLength(contentLength)
                            .contentEncoding(contentEncoding);

                /*
                    Handle special case for SSE
                 */
                    String bucketType = StringUtils.substringAfterLast(bucket, "-");
                    if (bucketMap.get(bucketType).getServerSideEncryption()) {
                        builderRequest
                                .serverSideEncryption(ServerSideEncryption.AES256);

                    }
                    PutObjectRequest request = builderRequest.build();
                    RequestBody body = RequestBody.fromInputStream(inputStream, contentLength);

                    return s3Client.putObject(request, body);

                }).toMaybe();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> putObject(S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                 "application/octet-stream", false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> putString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {

        Maybe<PutObjectResponse> retVal = Maybe.empty();

        if (!StringUtils.isEmpty(input)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            Long length = Integer.toUnsignedLong(input.getBytes(StandardCharsets.UTF_8).length);

            retVal = putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                    "text/plain", false);
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    // TODO - https://tracelink.jira.com/browse/TLNK-18548 -
    //  This is a temporary workaround for the MPF team,
    //  we will remove these methods once data services addresses the blocking issue
    @Override
    public Maybe<PutObjectResponse> putStringWithoutCheckingForExistingObject(S3TypeEnum s3TypeEnum,
                                                                              String keyRelative, String input) {
        Maybe<PutObjectResponse> retVal = Maybe.empty();

        if (!StringUtils.isEmpty(input)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            Long length = Integer.toUnsignedLong(input.getBytes(StandardCharsets.UTF_8).length);

            retVal = putObjectResponse(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                    "text/plain");
        }
        return retVal;
    }

    // TODO - Jira https://tracelink.jira.com/browse/TLNK-18548 -
    //  This is a temporary workaround for the MPF team,
    //  we will remove these methods once data services addresses the blocking issue
    /**
     * Makes the call to s3 to put the object in the given bucket information.
     *
     * @param bucket          S3 bucket
     * @param fullKey         prefix + keyRelative
     * @param inputStream     payload
     * @param contentEncoding the type of encoding to perform on the input stream.
     * @return {@code Maybe<PutObjectResponse>} Maybe.error of aws exception if encountered
     *     Maybe.empty if fullKey is empty or input stream is not available.
     */
    private Maybe<PutObjectResponse> putObjectResponse(String bucket, String fullKey, InputStream inputStream,
                                                       String contentEncoding) {
        Maybe<PutObjectResponse> retVal = Maybe.empty();

        if (!isEmpty(fullKey)) {
            Try<Long> available = Try.of(inputStream::available)
                    .map(Integer::toUnsignedLong);

            if (available.isFailure()) {
                return Maybe.empty();
            }
            Long contentLength = available.get();

            PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .contentLength(contentLength)
                    .contentEncoding(contentEncoding);
                /*
                    Handle special case for SSE
                 */
            String bucketType = StringUtils.substringAfterLast(bucket, "-");
            if (bucketMap.get(bucketType).getServerSideEncryption()) {
                builderRequest
                        .serverSideEncryption(ServerSideEncryption.AES256);

            }
            PutObjectRequest request = builderRequest.build();
            RequestBody body = RequestBody.fromInputStream(inputStream, contentLength);

            try {
                retVal = Maybe.just(Try.ofNullable(s3Client.putObject(request, body)).get());
            } catch (AwsServiceException | SdkClientException awsException) {
                contextLogger.error("S3 GetObject encountered an error: " + awsException.getMessage());
                retVal = Maybe.error(awsException);
            }
        }
        return retVal;
    }

    /**
     * internal implementation GET/READ (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @return {@code Maybe<ResponseBytes<GetObjectResponse>} Maybe.empty() means object doesn't exist
     *
     */
    private Maybe<ResponseBytes<GetObjectResponse>> getObject(String bucket, String fullKey) {
        Maybe<ResponseBytes<GetObjectResponse>> retVal = Maybe.empty();
        if (!isEmpty(fullKey)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            retVal = Try.of(() -> s3Client.getObject(request, ResponseTransformer.toBytes())).toMaybe();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ResponseBytes<GetObjectResponse>> getObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
    }

    /**
     * {@inheritDoc}
     */
    // TODO - https://tracelink.jira.com/browse/TLNK-18548 -
    //  This is a temporary workaround for the MPF team,
    //  we will remove these methods once data services addresses the blocking issue
    @Override
    public Maybe<String> getStringWithoutCheckingForExistingObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        return getObjectResponse(bucket, fullKey)
            .map(BytesWrapper::asInputStream)
            .map(is -> IOUtils.toString(is, Charset.defaultCharset()));
    }

    // TODO - https://tracelink.jira.com/browse/TLNK-18548 -
    //  This is a temporary workaround for the MPF team,
    //  we will remove these methods once data services addresses the blocking issue
    /**
     * internal implementation GET/READ (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @return {@code Maybe<ResponseBytes<GetObjectResponse>} Maybe.empty if fullKey is empty
     *
     */
    private Maybe<ResponseBytes<GetObjectResponse>> getObjectResponse(String bucket, String fullKey) {
        Maybe<ResponseBytes<GetObjectResponse>> retVal = Maybe.empty();
        if (!isEmpty(fullKey)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            try {
                retVal = Maybe.just(Try.ofNullable(
                        s3Client.getObject(request, ResponseTransformer.toBytes())).get());
            } catch (AwsServiceException | SdkClientException awsException) {
                contextLogger.error("S3 GetObject encountered an error: " + awsException.getMessage());
                retVal = Maybe.error(awsException);
            }
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<String> getString(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        Maybe<String> retVal = Maybe.empty();
        if (doesObjectExist(bucket, fullKey)) {
            retVal = Try.ofNullable(getObject(bucket, fullKey)
                .map(BytesWrapper::asInputStream)
                .map(is -> IOUtils.toString(is, Charset.defaultCharset()))).get();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<InputStream> getInputStream(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        Maybe<InputStream> retVal = Maybe.empty();
        if (doesObjectExist(bucket, fullKey)) {
            retVal = getObject(bucket, fullKey).map(BytesWrapper::asInputStream);
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    private Maybe<PutObjectResponse> updateObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding) {

        Maybe<PutObjectResponse> result = Maybe.empty();
        if (!isEmpty(fullKey)) {
            if (doesObjectExist(bucket, fullKey)) {
                result = putObject(bucket, fullKey, inputStream, contentEncoding, true);
            }
        }
        return result;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> updateObject(
            S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return updateObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                "application/octet-stream");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> updateString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {

        Maybe<PutObjectResponse> retVal = Maybe.empty();
        if (input != null) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            retVal = updateObject(
                    getBucketByType(s3TypeEnum),
                    generateKey(s3TypeEnum, keyRelative), inputStream, "text/plain");
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     * @return Maybe {@link ListObjectsV2Response}
     */
    @Override
    public Maybe<ListObjectsV2Response> listObjects(S3TypeEnum s3TypeEnum, String keyRelative) {

        Maybe<ListObjectsV2Response> retVal = Maybe.empty();
        if (!isEmpty(keyRelative)) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketByType(s3TypeEnum))
                    .prefix(generateKey(s3TypeEnum, keyRelative))
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            retVal = Try.of(() -> s3Client.listObjectsV2(request)).toMaybe();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListObjectsV2Response> listNextBatchOfObjects(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                  String continuationToken) {

        Maybe<ListObjectsV2Response> retVal = Maybe.empty();
        if (continuationToken != null) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketByType(s3TypeEnum))
                    .prefix(generateKey(s3TypeEnum, keyRelative))
                    .continuationToken(continuationToken)
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            retVal = Try.of(() -> s3Client.listObjectsV2(request)).toMaybe();
        }

        return retVal;
    }

    /**
     * public wrapper for DELETE
     * @param s3TypeEnum s3 compartment type
     * @param keyRelative user-specified key suffix
     * @return {@code Maybe<Boolean>} Maybe.empty() means object doesn't exist
     */
    @Override
    public Maybe<Boolean> delObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        Maybe<Boolean> retVal = Maybe.just(false);
        if (!isEmpty(keyRelative)) {
            if (doesObjectExist(bucket, fullKey)) {
                DeleteObjectRequest request = DeleteObjectRequest.builder()
                        .bucket(bucket)
                        .key(fullKey)
                        .build();
                retVal = Maybe.just(Try.run(() -> s3Client.deleteObject(request)).isSuccess());
            }
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative, byte[] bytes)
            throws InternalServerErrorException {
        return Try.of(() -> s3AsyncClient.putObject(
                builder -> porBuilder(
                        getBucketByType(s3TypeEnum),
                        generateKey(s3TypeEnum, keyRelative),
                        builder),
                AsyncRequestBody.fromBytes(bytes)).get()).toSingle();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<byte[]> getObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative)
            throws InternalServerErrorException {
        return Try.of(() -> s3AsyncClient.getObject(
                builder -> gorBuilder(
                        getBucketByType(s3TypeEnum),
                        generateKey(s3TypeEnum, keyRelative),
                        builder),
                AsyncResponseTransformer.toBytes()).get().asByteArray()).toMaybe();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<String> getPresignedUrl(S3TypeEnum s3TypeEnum, String keyRelative, int signatureDurationInMinutes) {
        return Single.fromCallable(() -> super.getPresignedUrlInternal(s3TypeEnum,
                keyRelative,
                signatureDurationInMinutes));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<byte[]> getPresignedObjectBytes(String presignedUrl) {
        return Single.fromCallable(() -> {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(new URI(presignedUrl))
                    .GET()
                    .build();

            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder()
                    .build()
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());

            return IOUtils.toByteArray(response.get().body());
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {

        return Single.fromCallable(() -> {
            CompletableFuture<CreateMultipartUploadResponse> response =
                    s3AsyncClient.createMultipartUpload(CreateMultipartUploadRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .build());
            return response.get();
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompletedPart> uploadPart(S3TypeEnum s3TypeEnum,
                                            String keyRelative,
                                            ByteBuffer buffer,
                                            Integer partNumber,
                                            String uploadId) {

        return Single.fromCallable(() -> {
            CompletableFuture<CompletedPart> part =
                    s3AsyncClient.uploadPart(UploadPartRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .uploadId(uploadId)
                            .partNumber(partNumber)
                            .build(), AsyncRequestBody.fromByteBuffer(buffer))
                            .thenApply(response -> CompletedPart.builder()
                                    .partNumber(partNumber)
                                    .eTag(response.eTag())
                                    .build());
            return part.get();
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                           String keyRelative,
                                                                           Collection<CompletedPart> parts,
                                                                           String uploadId) {
        return Single.fromCallable(() -> {
            CompleteMultipartUploadRequest completeMultipartUploadRequest =
                    CompleteMultipartUploadRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .uploadId(uploadId)
                            .multipartUpload(CompletedMultipartUpload.builder().parts(parts).build())
                            .build();

            CompletableFuture<CompleteMultipartUploadResponse> response =
                    s3AsyncClient.completeMultipartUpload(completeMultipartUploadRequest);

            return response.get();
        });

    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                     String keyRelative,
                                                                     String uploadId) {
        return Single.fromCallable(() -> {
            AbortMultipartUploadRequest abortMultipartUploadRequest =
                    AbortMultipartUploadRequest.builder()
                            .bucket(getBucketByType(s3TypeEnum))
                            .key(generateKey(s3TypeEnum, keyRelative))
                            .uploadId(uploadId)
                            .build();

            CompletableFuture<AbortMultipartUploadResponse> response =
                    s3AsyncClient.abortMultipartUpload(abortMultipartUploadRequest);

            return response.get();
        });
    }
}