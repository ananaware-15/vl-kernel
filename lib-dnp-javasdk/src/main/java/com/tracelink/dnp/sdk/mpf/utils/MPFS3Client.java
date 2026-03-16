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
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.SimpleS3MultiPartUpload;
import com.tracelink.dnp.sdk.exceptions.MPFIllegalArgumentException;
import com.tracelink.dnp.sdk.exceptions.WvConfigException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.s3.DynamicS3;
import com.tracelink.dnp.sdk.models.s3.EphemeralS3;
import com.tracelink.dnp.sdk.models.s3.IS3Category;
import com.tracelink.dnp.sdk.models.s3.QuarantineS3;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.models.s3.StaticS3;
import com.tracelink.dnp.sdk.models.s3.TransferS3;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Timer;
import io.netty.channel.ChannelOption;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.io.IOUtils;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectAttributes;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.Tagging;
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
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_GETOBJECTATTRIBUTES_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.S3_READ_REQUEST_LATENCY_TIMER;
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
    public static final String CONTENT_LENGTH = "Content-Length";
    public static final String CONTENT_TYPE = "Content-Type";
    public static final String S3_THROTTLING_ERROR_CODE = "SlowDown";

    private final S3AsyncClient s3AsyncClient;
    private final S3Client s3Client;
    private final S3Presigner s3Presigner;
    private final S3Configuration s3Configuration;
    private final Map<String, S3BucketConfiguration> bucketMap;
    private final String staticBucketName;
    private final String transferBucketName;
    private final ContextLogger contextLogger;
    private final Timer getObjectAttributesTimer;
    private final Timer s3ReadMetricTimer;
    private final Integer preSignedUrlExpiry;
    private volatile HttpClient httpClient;

    private static final List<Class<? extends IS3Category>> S3_BUCKET_TYPE_CLASSES = Lists.newArrayList(
            DynamicS3.class,
            StaticS3.class,
            EphemeralS3.class,
            TransferS3.class,
            QuarantineS3.class);

    /**
     * Constructor for MPFS3Client. Includes value to use for URL expiry.
     *
     * @param contextLogger         Logger
     * @param moduleContext         ModuleContext
     * @param preSignedUrlExpiry    Expiry to set on pre-signed URLs
     */
    public MPFS3Client(ContextLogger contextLogger, ModuleContext moduleContext,
                       Integer preSignedUrlExpiry) {
        this.contextLogger = contextLogger;
        AwsClientConfiguration awsClientConfiguration = AwsClientConfigRegistry
                .getConfig(contextLogger, moduleContext);
        this.s3Configuration = awsClientConfiguration.getS3Configuration();
        this.bucketMap = s3Configuration.getConfiguredBuckets().stream()
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketName, Function.identity()));
        this.s3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3AsyncClient);
        this.s3Client = SYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Client);
        this.s3Presigner = PRESIGNER_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Presigner);
        this.staticBucketName = getBucketName(StaticS3.class);
        this.transferBucketName = getBucketName(TransferS3.class);
        this.preSignedUrlExpiry = preSignedUrlExpiry;

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        s3ReadMetricTimer = metricRegistry.timer(MPFKafkaConsumer.class, S3_READ_REQUEST_LATENCY_TIMER);
        getObjectAttributesTimer = metricRegistry.timer(this.getClass(), S3_GETOBJECTATTRIBUTES_TIMER);
    }

    /**
     * Create asynchronous S3 Client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3AsyncClient
     */
    private synchronized S3AsyncClient createS3AsyncClient(AwsClientConfiguration awsClientConfiguration) {
        contextLogger.info("Creating S3 Async Client");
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
    private synchronized S3Client createS3Client(AwsClientConfiguration awsClientConfiguration) {
        contextLogger.info("Creating S3 Client");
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
    private synchronized S3Presigner createS3Presigner(AwsClientConfiguration awsClientConfiguration) {
        contextLogger.info("Creating S3 Pre-signed Client");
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
     * Generates a s3 key for a v2 message.
     *
     * @param keyRelative    Message processing ID
     * @param ownerId        the ownerId of the message
     * @param dataspace      data space
     * @return String key
     */
    public static String generateKeyV2(String keyRelative, String ownerId, String dataspace) {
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
     * Generate the s3 key for a workflow transaction object.
     * Format: static/[dataspace]/[appName]/ownerid=[ownerId]/[transactionObjectId]
     *
     * @param transactionObjectId   Key Relative
     * @param dataspace             Dataspace
     * @param appName               App Name
     * @param ownerId               Owner ID
     * @return  String full key
     */
    protected static String generateTransactionWorkflowObjectKey(String transactionObjectId, String dataspace,
                                                                 String appName, String ownerId) {
        String delimiter = "/";
        return String.join(delimiter, S3TypeEnum.STATIC.toString().toLowerCase(), dataspace, appName,
                PARTITION_BY_OWNER_ID + ownerId, transactionObjectId);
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
        return putObject(bytes, builderRequest);
    }

    /**
     * Writes an object to S3 with metadata.
     *
     * @param fullKey    Full key of object
     * @param bytes      the object in bytes
     * @param s3TypeEnum S3 bucket type where message object should be written
     * @param metadata   Metadata for modeled objects such as Transactions
     * @return the result of the PutObject operation
     */
    public Single<PutObjectResponse> putObjectAsBytes(
            String fullKey, byte[] bytes, S3TypeEnum s3TypeEnum, Map<String, String> metadata) {
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(getBucketName(s3TypeEnum))
                .key(fullKey)
                .metadata(metadata)
                .contentEncoding("application/octet-stream");
        return putObject(bytes, builderRequest);
    }

    /**
     * Puts an object into S3 with specified parameters.
     *
     * @param bytes Object
     * @param builderRequest Parameters
     * @return Response from S3
     */
    private Single<PutObjectResponse> putObject(
            byte[] bytes, PutObjectRequest.Builder builderRequest) {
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
     * @param contentType   type of content in inputStream
     * @param metadata      metadata to put with object
     * @return the result of the PutObject operation
     */
    private Maybe<PutObjectResponse> putObjectAsInputStream(String fullKey, InputStream inputStream, String contentType,
                                                            Map<String, String> metadata) {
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

        return new SimpleS3MultiPartUpload(staticBucketName,
                fullKey,
                metadata,
                s3AsyncClient,
                inputStream,
                contextLogger).execute();
    }

    /**
     * Copy s3 object from given sourcePresignedUrl to target destination s3 location in the static bucket.
     *
     * @param sourcePresignedUrl PresignedUrl of object to copy
     * @param destinationFullKey S3 location to copy object
     * @param ownerId            OwnerId to store in metadata of copied object
     * @return the contentLength of the copied file.
     */
    public Single<Long> copyPresignedUrl(String sourcePresignedUrl, String destinationFullKey, String ownerId) {
        return readPresignedUrl(sourcePresignedUrl).flatMap(httpResponse -> {
            int statusCode = httpResponse.statusCode();
            if (statusCode != 200) {
                String body = IOUtils.toString(httpResponse.body(), StandardCharsets.UTF_8);
                String excMessage =
                        String.format("Got back status %s when attempted to read the pre-signed url object."
                                + " Message - %s", statusCode, body);
                if (statusCode == 503) {
                    return Single.error(S3Exception.builder()
                            .statusCode(statusCode)
                            .message(excMessage)
                            .awsErrorDetails(AwsErrorDetails.builder()
                                    .errorCode(S3_THROTTLING_ERROR_CODE)
                                    .build())
                            .build());
                }

                if (statusCode == 500) {
                    return Single.error(S3Exception.builder()
                            .statusCode(statusCode)
                            .message(excMessage)
                            .build());
                }
                return Single.error(new BadRequestException(excMessage));
            }

            // get the content length and type from the response header
            Optional<String> contentLengthInStr = httpResponse.headers().firstValue(CONTENT_LENGTH);
            long contentLength = Long.parseLong(contentLengthInStr.orElse("0"));
            Optional<String> contentType = httpResponse.headers().firstValue(CONTENT_TYPE);
            // set the ownerId in the metadata
            Map<String, String> metadata = new HashMap<>();
            metadata.put("owner_id", ownerId);

            return putObjectAsInputStream(destinationFullKey, httpResponse.body(),
                    contentType.orElse(""),
                    metadata)
                    .map(ign -> contentLength).toSingle();
        });
    }

    /**
     * Reads a pre-signed URL and returns the HTTP response as an input stream.
     * Only visible for unit testing.
     *
     * @param sourcePresignedUrl The pre-signed URL to read from.
     * @return A Single containing the HTTP response as an input stream.
     */
    Single<HttpResponse<InputStream>> readPresignedUrl(String sourcePresignedUrl) {
        return Single.fromCallable(() -> {
            contextLogger.debug(() -> "Copying src pre-signed URL: " + sourcePresignedUrl);
            HttpRequest request = HttpRequest.newBuilder().uri(new URI(sourcePresignedUrl)).GET().build();
            CompletableFuture<HttpResponse<InputStream>> response = getHttpClient()
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
            return response.get();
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
     * Copy a file from a URI and then retrieve the copied file's size.
     *
     * @param sourceS3Type      Source S3 bucket type
     * @param sourceKey         Source key
     * @param destinationS3Type Destination S3 bucket type
     * @param destinationKey    Destination key
     * @return Single of contentLength
     */
    public Single<Long> copyObjectFromUriAndGetContentLength(S3TypeEnum sourceS3Type, String sourceKey,
                                                             S3TypeEnum destinationS3Type,
                                                             String destinationKey) {
        return copyObjectFromUri(sourceS3Type, sourceKey, destinationS3Type, destinationKey, contextLogger)
                .flatMap(response -> getObjectAttributes(destinationKey, destinationS3Type))
                .map(attrResp -> attrResp.objectSize() == null ? 0L : attrResp.objectSize());
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key S3 location to generate pre-signedurl for.
     * @param logger      ContextLogger
     * @return Generated pre-signed url.
     */
    public Single<String> generatePresignedUrl(String sourceS3Key, ContextLogger logger) {
        return Single.fromCallable(() -> generatePresignedUrlBucket(sourceS3Key, staticBucketName, logger))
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
        return Single.fromCallable(() -> generatePresignedUrlBucket(sourceS3Key, transferBucketName, logger))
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
    private String generatePresignedUrlBucket(String sourceS3Key, String bucket, ContextLogger logger)
            throws URISyntaxException {
        int urlExpiry;
        if (staticBucketName.equals(bucket)) {
            if (Objects.nonNull(preSignedUrlExpiry)) {
                urlExpiry = preSignedUrlExpiry;
            } else {
                urlExpiry = EnvironmentUtils.getMessageStaticUrlExpiryMinutes();
                logger.warn("MPFS3Client initialized without a value for pre-signed URL expiry. Environment variable"
                        + " value of {} minutes will be used instead", urlExpiry);
            }
        } else {
            urlExpiry = EnvironmentUtils.getMessageTransferUrlExpiryMinutes();
        }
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
            return Single.error(new MPFIllegalArgumentException("fullS3Key cannot be empty"));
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
            return Single.error(new MPFIllegalArgumentException("fullS3Key cannot be empty"));
        }
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> {
                    GetObjectRequest.Builder builder = GetObjectRequest.builder()
                            .bucket(transferBucketName)
                            .key(fullS3Key);

                    CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                            s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

                    return ScheduledRxUtils.singleFromFuture(completableFuture)
                            .doOnEvent((resp, err) -> sample.stop(s3ReadMetricTimer))
                            .onErrorResumeNext(err -> handleExceptionSingle(err, S3TypeEnum.TRANSFER,
                                    fullS3Key, null, logger));
                });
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


    /**
     * Get attributes of s3 object
     *
     * @param key           key to get
     * @param s3TypeEnum    Type of s3 bucket
     * @return      Single getObjectAttributesResponse
     */
    public Single<GetObjectAttributesResponse> getObjectAttributes(String key, S3TypeEnum s3TypeEnum) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> {
                    GetObjectAttributesRequest request = GetObjectAttributesRequest.builder().key(key)
                            .bucket(getBucketName(s3TypeEnum)).objectAttributes(ObjectAttributes.OBJECT_SIZE).build();
                    CompletableFuture<GetObjectAttributesResponse> completableFuture =
                            s3AsyncClient.getObjectAttributes(request);
                    return ScheduledRxUtils.singleFromFuture(completableFuture)
                            .doOnEvent((resp, err) -> sample.stop(getObjectAttributesTimer));
                });
    }

    /**
     * Get a Transaction Workflow Object from S3.
     *
     * @param transactionObjectId   Key relative
     * @param dataspace             Dataspace
     * @param appName               App Name
     * @param ownerId               Owner ID
     * @return  Single ResponseBytes of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> getTransactionWorkflowObject(String transactionObjectId,
                                                                                  String dataspace, String appName,
                                                                                  String ownerId) {
        return Single.fromCallable(() ->
                        generateTransactionWorkflowObjectKey(transactionObjectId, dataspace, appName, ownerId))
                .flatMap(key -> {
                    GetObjectRequest request = GetObjectRequest.builder().bucket(staticBucketName).key(key).build();
                    return ScheduledRxUtils.singleFromFuture(s3AsyncClient.getObject(request,
                            AsyncResponseTransformer.toBytes()));
                });
    }

    /**
     * Returns (and initializes if needed) the HTTP Client used in this class
     */
    protected HttpClient getHttpClient() {
        if (Objects.isNull(this.httpClient)) {
            synchronized (this) {
                if (Objects.isNull(this.httpClient)) {
                    this.httpClient = HttpClient.newBuilder().build();
                }
            }
        }
        return this.httpClient;
    }

    /**
     * Get the tags associated with an object.
     *
     * @param key           Full S3 Key
     * @param s3TypeEnum    S3 Tyoe
     * @return  Single of GetObjectTaggingResponse
     */
    protected Single<GetObjectTaggingResponse> getObjectTags(String key, S3TypeEnum s3TypeEnum) {
        GetObjectTaggingRequest request = GetObjectTaggingRequest.builder()
                .key(key)
                .bucket(getBucketName(s3TypeEnum))
                .build();
        return ScheduledRxUtils.singleFromFuture(s3AsyncClient.getObjectTagging(request));
    }

    /**
     * Put tags on an object.
     *
     * @param key           Full S3 Key
     * @param s3TypeEnum    S3 Type
     * @param tagging       Tags
     * @return Single of PutObjectTaggingResponse
     */
    protected Single<PutObjectTaggingResponse> putObjectTags(String key, S3TypeEnum s3TypeEnum, Tagging tagging) {
        PutObjectTaggingRequest request = PutObjectTaggingRequest.builder()
                .key(key)
                .bucket(getBucketName(s3TypeEnum))
                .tagging(tagging)
                .build();
        return ScheduledRxUtils.singleFromFuture(s3AsyncClient.putObjectTagging(request));
    }
}
