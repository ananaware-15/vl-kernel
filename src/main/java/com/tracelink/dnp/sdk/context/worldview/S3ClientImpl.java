package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.core.BytesWrapper;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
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
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest.Builder;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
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

import static org.apache.commons.lang3.StringUtils.isEmpty;


@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientImpl extends BaseS3Client implements S3Client {

    /**
     * Non-Rx Concrete S3Client Constructor
     * @param dataspace DNP dataspace
     * @param application DNP Application
     * @param clientConfig {@link AwsClientConfiguration}
     * @param contextLogger Shared Logger {@link ContextLogger}
     */
    public S3ClientImpl(
            String dataspace, String application, AwsClientConfiguration clientConfig, ContextLogger contextLogger) {
        super(dataspace, application, clientConfig, contextLogger);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Boolean doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        return super.doesObjectExistInternal(s3TypeEnum, keyRelative);
    }

    /**
     * internal implementation CREATE  (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @param inputStream payload
     * @return {@code Optional<PutObjectResponse> } Optional.empty() means object does not exist
     */
    private Try<PutObjectResponse> putObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding, Boolean update) {

        Try<Long> available = Try.of(inputStream::available)
                .map(Integer::toUnsignedLong);

        if (available.isFailure() || isEmpty(fullKey)) {
            return Try.failure(new IllegalArgumentException("key and invalid inputStream cannot be empty"));
        }
        Long contentLength = available.get();

        if (!doesObjectExist(bucket, fullKey) || update) {
            return Try.of(() -> {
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
            });
        }
        return Try.failure(new IllegalArgumentException(
                "Object already existed. Please set the update flag to overwrite"));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> putObject(S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                "application/octet-stream", false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> putString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {
        if (!isEmpty(input) && !isEmpty(keyRelative)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            Long length = Integer.toUnsignedLong(input.getBytes(StandardCharsets.UTF_8).length);

            return putObject(
                    getBucketByType(s3TypeEnum),
                    generateKey(s3TypeEnum, keyRelative), inputStream, "text/plain", false);

        }
        return Try.failure(new IllegalArgumentException("input and keyRelative cannot be empty"));
    }

    /**
     * internal implementation GET/READ (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @return {@code Optional<ResponseBytes> } Optional.empty() means object does not exist
     */
    @SuppressWarnings("rawtypes")
    private Try<ResponseBytes> getObject(String bucket, String fullKey) {
        if (!isEmpty(fullKey)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            return Try.of(() -> s3Client.getObject(request, ResponseTransformer.toBytes()));
        }
        return Try.failure(new IllegalArgumentException("S3 fullKey cannot be empty"));
    }

    /**
     * {@inheritDoc}
     */
    @SuppressWarnings("rawtypes")
    @Override
    public Try<ResponseBytes> getObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<String> getString(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        if (doesObjectExist(bucket, fullKey)) {
            return getObject(bucket, fullKey)
                        .map(BytesWrapper::asInputStream)
                        .mapTry(is -> IOUtils.toString(is, Charset.defaultCharset()));
        }

        return Try.failure(
                new NotFoundException(String.format("S3 object in bucket %s, fullKey %s does not exist",
                        bucket,
                        fullKey)));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<InputStream> getInputStream(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        if (doesObjectExist(bucket, fullKey)) {
            return getObject(bucket, fullKey).map(BytesWrapper::asInputStream);
        }
        return Try.failure(
                new NotFoundException(String.format("S3 object in bucket %s, fullKey %s does not exist",
                        bucket,
                        fullKey)));
    }

    /**
     * internal implementation UPDATE (Should be used for internal calls)
     *  NOTE this just prefaces putObject with a a check.
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @param inputStream payload
     * @return {@code Optional<PutObjectResponse> } Optional.empty() means object does not exist
     */
    private Try<PutObjectResponse> updateObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding) {
        if (!isEmpty(fullKey)) {
            if (doesObjectExist(bucket, fullKey)) {
                Try.of(() -> putObject(bucket, fullKey, inputStream, contentEncoding, true));
            }
            return Try.failure(
                    new NotFoundException(String.format("S3 object in bucket %s, fullKey %s does not exist",
                            bucket,
                            fullKey)));
        }
        return Try.failure(new IllegalArgumentException("fullKey cannot be empty"));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> updateObject(
            S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return updateObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                "application/octet-stream");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<PutObjectResponse> updateString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {
        if (!isEmpty(input) && !isEmpty(keyRelative)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            return updateObject(
                    getBucketByType(s3TypeEnum),
                    generateKey(s3TypeEnum, keyRelative), inputStream, "text/plain");
        }
        return Try.failure(new IllegalArgumentException("input and keyRelative cannot be empty"));
    }

    /**
     * {@inheritDoc}
     * @return Try {@link ListObjectsV2Response}
     */
    @Override
    public Try<ListObjectsV2Response> listObjects(S3TypeEnum s3TypeEnum, String keyRelative) {
        if (!isEmpty(keyRelative)) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketByType(s3TypeEnum))
                    .prefix(generateKey(s3TypeEnum, keyRelative))
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            return Try.of(() -> s3Client.listObjectsV2(request));
        }
        return Try.failure(new IllegalArgumentException("keyRelative cannot be empty"));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<ListObjectsV2Response> listNextBatchOfObjects(
            S3TypeEnum s3TypeEnum, String keyRelative, String continuationToken) {
        if (continuationToken != null) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketByType(s3TypeEnum))
                    .prefix(generateKey(s3TypeEnum, keyRelative))
                    .continuationToken(continuationToken)
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            return Try.of(() -> s3Client.listObjectsV2(request));
        }
        return Try.failure(new IllegalArgumentException("continuationToken cannot be empty"));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Boolean delObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        boolean retVal = false;
        if (!isEmpty(keyRelative)) {
            if (doesObjectExist(bucket, fullKey)) {
                DeleteObjectRequest request = DeleteObjectRequest.builder()
                        .bucket(bucket)
                        .key(fullKey)
                        .build();
                retVal = Try.run(() -> s3Client.deleteObject(request)).isSuccess();
            }
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void putObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative, byte[] bytes)
            throws InternalServerErrorException {
        Try.of(
                () -> Maybe.fromFuture(s3AsyncClient.putObject(
                        builder -> porBuilder(
                                getBucketByType(s3TypeEnum),
                                generateKey(s3TypeEnum, keyRelative),
                                builder),
                        AsyncRequestBody.fromBytes(bytes))
                        .toCompletableFuture())
                        .blockingGet())
                .orElseThrow(this::throwInternalServerError);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public byte[] getObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative) throws InternalServerErrorException {
        return Try.of(
                () -> Maybe.fromFuture(s3AsyncClient.getObject(
                        builder -> gorBuilder(
                                getBucketByType(s3TypeEnum),
                                generateKey(s3TypeEnum, keyRelative),
                                builder),
                        AsyncResponseTransformer.toBytes())
                        .toCompletableFuture())
                        .blockingGet())
                .orElseThrow(this::throwInternalServerError)
                .asByteArray();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<String> getPresignedUrl(S3TypeEnum s3TypeEnum, String keyRelative, int signatureDurationInMinutes) {
        return Try.of(() -> super.getPresignedUrlInternal(s3TypeEnum, keyRelative, signatureDurationInMinutes));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<byte[]> getPresignedObjectBytes(String presignedUrl) {
        return Try.of(() -> {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(new URI(presignedUrl))
                    .GET()
                    .build();

            HttpResponse<InputStream> httpResponse = HttpClient.newBuilder()
                    .build()
                    .send(request, HttpResponse.BodyHandlers.ofInputStream());

            return IOUtils.toByteArray(httpResponse.body());
        }).filter(byteResponse -> byteResponse != null && byteResponse.length > 0);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        CreateMultipartUploadRequest createMultipartUploadRequest = CreateMultipartUploadRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative))
                .build();

        return Try.of(() -> s3Client.createMultipartUpload(createMultipartUploadRequest));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CompletedPart> uploadPart(S3TypeEnum s3TypeEnum,
                                         String keyRelative,
                                         ByteBuffer buffer,
                                         Integer partNumber,
                                         String uploadId) {
        UploadPartRequest uploadPartRequest = UploadPartRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative))
                .uploadId(uploadId)
                .partNumber(partNumber)
                .build();

        return Try.of(CompletedPart.builder()
                .partNumber(partNumber)
                .eTag(s3Client
                        .uploadPart(uploadPartRequest, RequestBody.fromByteBuffer(buffer))
                        .eTag())::build);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                        String keyRelative,
                                                                        Collection<CompletedPart> parts,
                                                                        String uploadId) {
        CompletedMultipartUpload completedMultipartUpload = CompletedMultipartUpload.builder().parts(parts).build();

        CompleteMultipartUploadRequest completeMultipartUploadRequest =
                CompleteMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .multipartUpload(completedMultipartUpload).build();

        return Try.of(() -> s3Client.completeMultipartUpload(completeMultipartUploadRequest));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Try<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                  String keyRelative,
                                                                  String uploadId) {
        AbortMultipartUploadRequest abortMultipartUploadRequest =
                AbortMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .build();

        return Try.of(() -> s3Client.abortMultipartUpload(abortMultipartUploadRequest));
    }
}
