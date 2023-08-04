/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.exceptions.WvConfigException;
import com.tracelink.dnp.sdk.models.s3.DynamicS3;
import com.tracelink.dnp.sdk.models.s3.EphemeralS3;
import com.tracelink.dnp.sdk.models.s3.IS3Category;
import com.tracelink.dnp.sdk.models.s3.QuarantineS3;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.models.s3.StaticS3;
import com.tracelink.dnp.sdk.models.s3.TransferS3;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.netty.channel.ChannelOption;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.io.IOUtils;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;

import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.BaseS3Client.PARTITION_BY_OWNER_ID;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;

/**
 * Class that holds the AWS S3 async client with increased concurrency, used
 * for making calls to write/read files on S3 in the Static bucket.
 */
public class MPFS3Client {
    public static final String PARTITION_BY_DATASPACE = "dataspace=";
    private static final ConcurrentMap<AwsClientConfiguration, S3AsyncClient> ASYNC_CLIENT_MAP =
            Maps.newConcurrentMap();
    private static final ConcurrentMap<AwsClientConfiguration, S3Client> SYNC_CLIENT_MAP = Maps.newConcurrentMap();
    private static final ConcurrentMap<AwsClientConfiguration, S3Presigner> PRESIGNER_MAP = Maps.newConcurrentMap();
    public static final String NO_SUCH_KEY_EXCEPTION = "NoSuchKeyException";
    public static final String VERSION_DOES_NOT_EXIST = "The specified version does not exist";
    public static final String INVALID_VERSION_ID_SPECIFIED = "Invalid version id specified";
    public static final String KEY_RELATIVE_NOT_FOUND = "keyRelative %s not found";
    public static final String VERSION_ID_NOT_FOUND_FOR_KEY_RELATIVE = "versionId: %s not found for keyRelative: %s";
    private final S3AsyncClient s3AsyncClient;
    private final S3Client s3Client;
    private final S3Presigner s3Presigner;
    private final S3Configuration s3Configuration;
    private final Map<String, S3BucketConfiguration> bucketMap;
    private final String dynamicBucketName;
    private final String staticBucketName;
    private final String transferBucketName;
    private final TLMessagePipelineManager pipelineManager;
    private static final List<Class<? extends IS3Category>> S3_BUCKET_TYPE_CLASSES = Lists.newArrayList(
            DynamicS3.class,
            StaticS3.class,
            EphemeralS3.class,
            TransferS3.class,
            QuarantineS3.class);

    /**
     * Constructor for MPFS3Client
     *
     * @param pipelineManager   Pipeline Manager for app
     */
    public MPFS3Client(TLMessagePipelineManager pipelineManager) {
        this.pipelineManager = pipelineManager;
        AwsClientConfiguration awsClientConfiguration = AwsClientConfigRegistry
                .getConfig(pipelineManager.getContextLogger(), pipelineManager.getModuleContext());
        this.s3Configuration = awsClientConfiguration.getS3Configuration();
        this.bucketMap = s3Configuration.getConfiguredBuckets().stream()
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketName, Function.identity()));
        this.dynamicBucketName = getBucketName(DynamicS3.class);
        this.s3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3AsyncClient);
        this.s3Client = SYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Client);
        this.s3Presigner = PRESIGNER_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Presigner);
        this.staticBucketName = getBucketName(StaticS3.class);
        this.transferBucketName = getBucketName(TransferS3.class);
    }

    /**
     * Create asynchronous S3 Client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3AsyncClient
     */
    private S3AsyncClient createS3AsyncClient(AwsClientConfiguration awsClientConfiguration) {
        return S3AsyncClient.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .httpClientBuilder(NettyNioAsyncHttpClient.builder()
                        .connectionTimeout(Duration.ofSeconds(10))
                        .putChannelOption(ChannelOption.SO_KEEPALIVE, true)
                        .maxConcurrency(1024)
                        .connectionAcquisitionTimeout(Duration.ofSeconds(60))
                        .maxPendingConnectionAcquires(20_000))
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Create synchronous S3 client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3Client
     */
    private S3Client createS3Client(AwsClientConfiguration awsClientConfiguration) {
        return S3Client.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Create S3 presigner
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3Presigner
     */
    private S3Presigner createS3Presigner(AwsClientConfiguration awsClientConfiguration) {
        return S3Presigner.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Overloaded method that wraps its "sibling", by converting the Enum to the BucketType classes.
     *
     * @param s3TypeEnum s3 type enum
     * @return bucket name
     */
    private String getBucketName(S3TypeEnum s3TypeEnum) {
        switch (s3TypeEnum) {
            case TRANSFER:
                return getBucketName(TransferS3.class);
            case DYNAMIC:
                return getBucketName(DynamicS3.class);
            default:
                // For now we'll return the Static type for default.
                return getBucketName(StaticS3.class);
        }
    }

    /**
     * Get s3 bucket name based on the given bucket class.
     *
     * @param s3BucketClass S3 bucket class
     * @return S3 bucket name corresponding to given bucket class
     */
    private String getBucketName(Class<? extends IS3Category> s3BucketClass) {
        return getBucketNamesForS3TypeMap()
                .getOrDefault(s3BucketClass, Lists.newArrayList())
                .stream()
                .map(bucketName -> bucketMap.getOrDefault(bucketName, null))
                .filter(Objects::nonNull)
                .map(S3BucketConfiguration::getBucket)
                .findFirst()
                .orElse("");
    }

    private Map<Class<? extends IS3Category>, List<String>> getBucketNamesForS3TypeMap() {
        if (!s3Configuration.getS3Category2BucketMap().isEmpty()) {
            return s3Configuration.getS3Category2BucketMap();
        } else {
            Map<Class<? extends IS3Category>, List<String>> mapping = Maps.newHashMap();

            s3Configuration.getS3Category2BucketMappings().forEach(m -> {

                Try<Class<? extends IS3Category>> clazzTry = Try.of(() -> S3_BUCKET_TYPE_CLASSES.stream()
                        .filter(is3Category -> (Objects.equals(Optional.ofNullable(is3Category)
                                .map(Class::getSimpleName)
                                .orElse(""), m.getS3Category())))
                        .findFirst().orElseThrow(() -> new WvConfigException("s3Type class not found "
                                + m.getS3Category())));

                clazzTry.onSuccess(clazz -> mapping.put(clazz, m.getBucketList()));
            });

            s3Configuration.setS3Category2BucketMap(mapping);
            return mapping;
        }
    }

    /**
     * Generate an MPF V1 S3 Key.
     *
     * @param keyRelative Key relative
     * @param dataspace   Data space
     * @return String key
     * @deprecated Only for V1. For V2 use {@link MPFS3Client#generateKeyV2(String, String, String)}
     */
    @Deprecated
    protected String generateKeyV1(String keyRelative, String dataspace) {
        String delimiter = "/";
        return String.join(delimiter,
                S3TypeEnum.DYNAMIC.toString().toLowerCase(),
                dataspace,
                GlobalConstants.MPF_SYSTEM_NAME,
                keyRelative
        );
    }

    /**
     * Generates a s3 key for a v2 message.
     *
     * @param keyRelative    Message processing ID
     * @param ownerId        the ownerId of the message
     * @param dataspace      data space
     * @return String key
     */
    protected static String generateKeyV2(String keyRelative, String ownerId, String dataspace) {
        String delimiter = "/";
        return String.join(delimiter,
                GlobalConstants.MPF_SYSTEM_NAME,
                MessageUtils.getGuidFirst2CharsFromId(keyRelative),
                PARTITION_BY_DATASPACE + dataspace,
                PARTITION_BY_OWNER_ID + ownerId,
                keyRelative
        );
    }

    /**
     * Generates a s3 key for a v2 message in the old style to be stored in the static bucket (no messageProcessingId
     * prefix)
     *
     * @param keyRelative   Message processing ID
     * @param ownerId       the ownerId of the message
     * @param publishedDate date message was published
     * @param dataspace     data space
     * @return String key
     */
    protected static String generateStaticLegacyKeyV2(String keyRelative, String ownerId, String publishedDate,
                                                String dataspace) {
        return generateLegacyKeyV2(keyRelative, ownerId, publishedDate, dataspace, S3TypeEnum.STATIC);
    }

    /**
     * Generates a s3 key for a v2 message in the old style to be stored in the transfer bucket (no messageProcessingId
     * prefix)
     *
     * @param keyRelative   Message processing ID
     * @param ownerId       the ownerId of the message
     * @param publishedDate date message was published
     * @param dataspace     data space
     * @return String key
     */
    protected static String generateTransferLegacyKeyV2(String keyRelative, String ownerId, String publishedDate,
                                                      String dataspace) {
        return generateLegacyKeyV2(keyRelative, ownerId, publishedDate, dataspace, S3TypeEnum.TRANSFER);
    }

    /**
     * Generates a s3 key for a v2 message in the old style (no messageProcessingId prefix)
     *
     * @param keyRelative   Message processing ID
     * @param ownerId       the ownerId of the message
     * @param publishedDate date message was published
     * @param dataspace     data space
     * @param s3TypeEnum    Type of s3 bucket
     * @return String key
     */
    private static String generateLegacyKeyV2(String keyRelative, String ownerId, String publishedDate,
                                              String dataspace, S3TypeEnum s3TypeEnum) {
        String delimiter = "/";
        return String.join(delimiter,
                s3TypeEnum.toString().toLowerCase(),
                dataspace,
                GlobalConstants.MPF_SYSTEM_NAME,
                publishedDate,
                ownerId,
                keyRelative
        );
    }


    /**
     * Writes an v1 message object to S3
     *
     * @param keyRelative the key
     * @param bytes       the object in bytes
     * @param dataspace   the dataspace
     * @return the result of the PutObject operation
     */
    public Single<PutObjectResponse> putObjectAsBytes(String keyRelative, byte[] bytes, String dataspace) {
        String fullKey = generateKeyV1(keyRelative, dataspace);
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(dynamicBucketName)
                .key(fullKey)
                .contentEncoding("application/octet-stream");

        // build and execute the request
        PutObjectRequest request = builderRequest.build();
        CompletableFuture<PutObjectResponse> response =
                s3AsyncClient.putObject(request, AsyncRequestBody.fromBytes(bytes));
        return ScheduledRxUtils.singleFromFuture(response);
    }

    /**
     * Writes a v2 message object to S3
     *
     * @param fullKey    Full key of object
     * @param bytes      the object in bytes
     * @param s3TypeEnum S3 bucket type where message object should be written
     * @return the result of the PutObject operation
     */
    public Single<PutObjectResponse> putObjectAsBytes(String fullKey, byte[] bytes, S3TypeEnum s3TypeEnum) {
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(getBucketName(s3TypeEnum))
                .key(fullKey)
                .contentEncoding("application/octet-stream");
        // build and execute the request
        PutObjectRequest request = builderRequest.build();
        CompletableFuture<PutObjectResponse> response =
                s3AsyncClient.putObject(request, AsyncRequestBody.fromBytes(bytes));
        return ScheduledRxUtils.singleFromFuture(response);
    }

    /**
     * Writes an object to S3 as an inputStream
     *
     * @param fullKey       Full key of object
     * @param inputStream   the object as an input stream
     * @param contentLength length of content in inputStream
     * @param contentType   type of content in inputStream
     * @param metadata      metadata to put with object
     * @param contextLogger Context Logger
     * @return the result of the PutObject operation
     */
    private Maybe<PutObjectResponse> putObjectAsInputStream(String fullKey, InputStream inputStream,
                                                            long contentLength, String contentType,
                                                            Map<String, String> metadata,
                                                            ContextLogger contextLogger) {
        // build the put object request
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(staticBucketName)
                .key(fullKey)
                .contentEncoding(contentType);

        // if metadata is provided, add to request
        if (metadata != null && metadata.size() > 0) {
            builderRequest.metadata(metadata);
        }

        // using a sync client to get the input stream of the object (stream not available in async client)
        // since it is a blocking call, executing it with a different thread
        contextLogger.debug(() -> "Putting object in s3 at key " + fullKey + " to the " + staticBucketName + " bucket");
        return pipelineManager.getVertx().rxExecuteBlocking(promise ->
                        Try.of(() -> s3Client.putObject(builderRequest.build(),
                                        RequestBody.fromInputStream(inputStream, contentLength)))
                                .onSuccess(putObjectResponse -> Try.run(inputStream::close)
                                        .andFinally(() -> promise.complete(putObjectResponse)).get())
                                .onFailure(promise::fail))
                .map(o -> (PutObjectResponse) o);
    }

    /**
     * Copy s3 object from given sourcePresignedUrl to target destination s3 location in the static bucket.
     *
     * @param sourcePresignedUrl PresignedUrl of object to copy
     * @param destinationFullKey S3 location to copy object
     * @param ownerId            OwnerId to store in metadata of copied object
     * @param contextLogger      Context Logger
     * @return the result of the PutObject operation to copy the object.
     */
    public Single<PutObjectResponse> copyPresignedUrl(String sourcePresignedUrl, String destinationFullKey,
                                                      String ownerId,
                                                      ContextLogger contextLogger) {
        return Single.fromCallable(() -> {
            contextLogger.debug(() -> "Copying src pre-signed URL: " + sourcePresignedUrl);
            HttpRequest request = HttpRequest.newBuilder().uri(new URI(sourcePresignedUrl)).GET().build();
            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder().build()
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
            return response.get();
        }).flatMap(httpResponse -> {
            int statusCode = httpResponse.statusCode();
            if (statusCode != 200) {
                String body = IOUtils.toString(httpResponse.body(), StandardCharsets.UTF_8);
                String message =
                        String.format("Got back status %s when attempted to read the pre-signed url object."
                                + " Message - %s", statusCode, body);
                return Single.error(new BadRequestException(message));
            }

            // get the content length and type from the response header
            Optional<String> contentLengthInStr = httpResponse.headers().firstValue("Content-Length");
            long contentLength = Long.parseLong(contentLengthInStr.orElse("0"));
            Optional<String> contentType = httpResponse.headers().firstValue("Content-Type");

            // set the ownerId in the metadata
            Map<String, String> metadata = new HashMap<>();
            metadata.put("owner_id", ownerId);

            return putObjectAsInputStream(destinationFullKey, httpResponse.body(), contentLength,
                    contentType.orElse(""), metadata, contextLogger).toSingle();
        });
    }

    /**
     * Copy s3 object from a source URI to a destination URI
     *
     * @param sourceS3Type          source bucket type
     * @param sourceKey             source URI
     * @param destinationS3Type     destination bucket type
     * @param destinationKey        destination URI
     * @param contextLogger         Context Logger
     * @return                      CopyObjectResponse
     */
    public Single<CopyObjectResponse> copyObjectFromUri(S3TypeEnum sourceS3Type, String sourceKey,
                                                        S3TypeEnum destinationS3Type,
                                                        String destinationKey, ContextLogger contextLogger) {
        contextLogger.debug(() -> "copyObjectFromUri for source type and key : " + sourceS3Type.toString() + " "
                + sourceKey + " to destination type and key " + destinationS3Type.toString() + " " + destinationKey);
        CopyObjectRequest request = CopyObjectRequest.builder()
                .sourceBucket(getBucketName(sourceS3Type))
                .sourceKey(sourceKey)
                .destinationBucket(getBucketName(destinationS3Type))
                .destinationKey(destinationKey).build();

        CompletableFuture<CopyObjectResponse> completableFuture =
                s3AsyncClient.copyObject(request);

        return ScheduledRxUtils.singleFromFuture(completableFuture)
                .onErrorResumeNext(err -> handleExceptionSingle(err, sourceS3Type, sourceKey, null, contextLogger));
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key S3 location to generate pre-signedurl for.
     * @param logger      ContextLogger
     * @return Generated pre-signed url.
     */
    public Single<String> generatePresignedUrl(String sourceS3Key, ContextLogger logger) {
        return Single.fromCallable(() -> generatePresignedUrlBucket(sourceS3Key, staticBucketName))
                .onErrorResumeNext(err -> handleExceptionSingle(err, S3TypeEnum.STATIC, sourceS3Key, null, logger));
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key S3 location to generate pre-signedurl for.
     * @param logger      ContextLogger
     * @return Generated pre-signed url.
     */
    public Single<String> generatePresignedUrlTransfer(String sourceS3Key, ContextLogger logger) {
        return Single.fromCallable(() -> generatePresignedUrlBucket(sourceS3Key, transferBucketName))
                .onErrorResumeNext(err -> handleExceptionSingle(err, S3TypeEnum.TRANSFER, sourceS3Key, null, logger));
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key   S3 location to generate pre-signedurl for.
     * @param bucket        S3 bucket to generate pre-signedurl for.
     * @return Generated pre-signed url.
     * @throws URISyntaxException If generated a bad presigned url
     */
    private String generatePresignedUrlBucket(String sourceS3Key, String bucket) throws URISyntaxException {
        int urlExpiry = staticBucketName.equals(bucket)
                ? EnvironmentUtils.getMessageStaticUrlExpiryMinutes()
                : EnvironmentUtils.getMessageTransferUrlExpiryMinutes();
        GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                .bucket(bucket)
                .key(sourceS3Key)
                .build();
        GetObjectPresignRequest getObjectPresignRequest = GetObjectPresignRequest.builder()
                .getObjectRequest(getObjectRequest)
                .signatureDuration(Duration.ofMinutes(urlExpiry))
                .build();
        PresignedGetObjectRequest presignedRequest = s3Presigner.presignGetObject(getObjectPresignRequest);
        return presignedRequest.url().toURI().toString();
    }

    /**
     * Reads a v1 message file from S3
     *
     * @param keyRelative the key
     * @param dataspace   the dataspace
     * @return Single of GetObjectResponse
     * @deprecated This is for V1 use only and will be removed when v1 code is
     */
    @Deprecated
    public Single<ResponseBytes<GetObjectResponse>> readFromS3(String keyRelative, String dataspace) {
        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(new IllegalArgumentException("keyRelative cannot be empty"));
        }
        String fullKey = generateKeyV1(keyRelative, dataspace);
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(dynamicBucketName)
                .key(fullKey);

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    /**
     * Reads a v2 message file from S3
     *
     * @param fullS3Key full s3 key of object to read from s3
     * @param versionId version of object to read from s3
     * @param logger    ContextLogger
     * @return Single of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> readV2MessageFromS3(String fullS3Key, String versionId,
                                                                        ContextLogger logger) {
        // handle empty fullS3Key
        if (isEmpty(fullS3Key)) {
            return Single.error(new IllegalArgumentException("fullS3Key cannot be empty"));
        }
        logger.debug(() -> "Reading key " + fullS3Key + " from bucket: " + staticBucketName);
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(staticBucketName)
                .key(fullS3Key);
        if (isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture)
                .onErrorResumeNext(err -> handleExceptionSingle(err, S3TypeEnum.STATIC, fullS3Key, versionId, logger));
    }

    /**
     * Reads a v2 message file from S3 transfer bucket
     *
     * @param fullS3Key full s3 key of object to read from s3
     * @param logger    ContextLogger
     * @return Single of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> readV2MessageFromS3Transfer(String fullS3Key,
                                                                                ContextLogger logger) {
        logger.debug(() -> "readV2MessageFromS3Transfer() key: " + fullS3Key);
        // handle empty fullS3Key
        if (isEmpty(fullS3Key)) {
            return Single.error(new IllegalArgumentException("fullS3Key cannot be empty"));
        }
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(transferBucketName)
                .key(fullS3Key);

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture)
                .onErrorResumeNext(err -> handleExceptionSingle(err, S3TypeEnum.TRANSFER, fullS3Key, null, logger));
    }

    /**
     * Determine if an object currently exists in the transfer bucket.
     *
     * @param key       Key to file
     * @param logger    ContextLogger
     * @return Single of true if the file exists in the transfer bucket, else false
     */
    public Single<Boolean> doesObjectExistInTransfer(String key, ContextLogger logger) {
        logger.debug(() -> "doesObjectExistInTransfer() key: " + key);
        GetObjectAttributesRequest request = GetObjectAttributesRequest.builder()
                .key(key)
                .bucket(transferBucketName)
                .build();

        CompletableFuture<GetObjectAttributesResponse> future = s3AsyncClient.getObjectAttributes(request);

        return ScheduledRxUtils.singleFromFuture(future)
                .map(resp -> true)
                .onErrorReturn(err -> false);
    }

    /**
     * Internal method to handle S3 exceptions
     *
     * @param ex          exception
     * @param s3Type      S3 Bucket type
     * @param keyRelative S3 Key
     * @param versionId   Version ID
     * @param logger      ContextLogger
     * @return Single error
     */
    protected Single handleExceptionSingle(Throwable ex, S3TypeEnum s3Type, String keyRelative, String versionId,
                                           ContextLogger logger) {
        if (ex instanceof NoSuchKeyException
                || (ex.getMessage() != null && ex.getMessage().contains(NO_SUCH_KEY_EXCEPTION))) {
            logger.debug("Trying to access s3Type: {}, keyRelative: {} : NoSuchKeyException. "
                    + "Returning Single.error()", s3Type, keyRelative, ex);
            return Single.error(new NotFoundException(String.format(KEY_RELATIVE_NOT_FOUND, keyRelative), ex));
        }
        if (ex.getMessage() != null && (ex.getMessage().contains(VERSION_DOES_NOT_EXIST)
                || ex.getMessage().contains(INVALID_VERSION_ID_SPECIFIED))) {
            logger.debug("Trying to access s3Type: {}, keyRelative: {} : InvalidVersionId. "
                    + "Returning Single.error()", s3Type, keyRelative, ex);
            return Single.error(new NotFoundException(String.format(VERSION_ID_NOT_FOUND_FOR_KEY_RELATIVE,
                    versionId, keyRelative), ex));
        }
        logger.debug("Trying to access s3Type: {}, keyRelative: {} : {}. ",
                s3Type, keyRelative, ex.getClass().getSimpleName(), ex);
        return Single.error(ex);
    }
}
