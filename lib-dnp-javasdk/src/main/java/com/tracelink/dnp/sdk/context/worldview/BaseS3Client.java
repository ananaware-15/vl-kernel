package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedUrlParams;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv3.DatameshPipelineManagerDataMeshFactV3;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.S3ObjectMetadataInternal;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.exceptions.S3ClientInternalException;
import com.tracelink.dnp.sdk.exceptions.WvConfigException;
import com.tracelink.dnp.sdk.models.s3.DynamicS3;
import com.tracelink.dnp.sdk.models.s3.EphemeralS3;
import com.tracelink.dnp.sdk.models.s3.IS3Category;
import com.tracelink.dnp.sdk.models.s3.QuarantineS3;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.models.s3.StaticS3;
import com.tracelink.dnp.sdk.models.s3.TransferS3;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.CaseUtils;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.businessRule.BusinessRuleValidatorManager;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import com.tracelink.wv.utils.schema.Schema;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wv.utils.util.json.JsonUtils;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.DeleteMarkerEntry;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.GetObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsRequest;
import software.amazon.awssdk.services.s3.model.ListObjectVersionsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.MetadataDirective;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_SYSTEM_NAME;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.isNull;
import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * Class to hold common functionalities between rx and non-rx client
 */
public abstract class BaseS3Client extends BaseWorldviewClient {

    public static final String PARTITION_BY_OWNER_ID = "ownerid=";
    public static final String TRANSITION_TO_OLD_PATH_TOKEN = "NTNv7j0TuYARvmNMmWXo6fKvM4o6nv/aUi9ryX38ZH+L1bkrnD1"
            + "ObOQ8JAUmHCBq7Iy7otZcyAagBLHVKvvYaIpmMuxmARQ97jUVG16Jkpkp1wXOPsrF9zwew6TpczyHkHgX5EuLg2Mew";
    public static final String OLD_PATH_ID = "6g8xa907";
    public static final String NEW_PATH_ID = "eot4csj3";
    protected Map<String, S3BucketConfiguration> bucketMap;
    protected Map<Class<? extends IS3Category>, List<String>> s3TypeToBucketMap;
    protected String defaultBucketName;
    public static final String LATEST_VERSION_GUID = "00000000-0000-0000-0000-000000000000";
    public static final String VERSION_DELIMITER = "#";
    public static final int SIZE_5_MB = 1048576;

    protected final S3Presigner presigner;
    protected final S3Configuration s3Configuration;
    protected final S3Client s3Client;
    protected final S3AsyncClient s3AsyncClient;
    protected final Vertx vertx;
    protected final ModuleContext moduleContext;
    protected final MessageClient messageClient;
    protected final MessageClientRx messageClientRx;
    protected final WriteRequestProcessorChain writeRequestProcessorChain;

    protected boolean isLinkingOn;
    protected Set<String> linkingOffObjectTypes;
    boolean isAccessControlsDisabled;
    protected WvFactGenerationConfig wvFactGenerationConfig;
    protected TLAuthzTokenClient tokenClient;
    protected RedisClient redisClient;
    protected Boolean enableS3BackwardCompatibility;

    // It acts as local cache to keep track of, whether s3 files should be checked on old path or not
    // while processing the request.
    protected Map<String, Boolean> s3FileToBeCheckedOnOldPath = new ConcurrentHashMap<>();

    // type of buckets supported
    protected static final List<Class<? extends IS3Category>> S3_BUCKET_TYPE_CLASSES = Lists.newArrayList(
            DynamicS3.class,
            StaticS3.class,
            EphemeralS3.class,
            TransferS3.class,
            QuarantineS3.class);

    // type of buckets that supports versioning
    protected static final List<S3TypeEnum> S3_ENUM_TYPES_WITH_VERSIONING = Lists.newArrayList(S3TypeEnum.STATIC);
    protected static final String HTTP_HEADER_X_AMZ_SERVER_SIDE_ENCRYPTION = "x-amz-server-side-encryption";
    protected static final String SCHEMA_PREFIX = "schema-";
    protected static final String HTTP_HEADER_CONTENT_TYPE = "Content-Type";
    protected static final String HTTP_HEADER_CONTENT_DISPOSITION = "Content-Disposition";


    protected BaseS3Client(Vertx vertx,
                           DnpHeaderData dnpHeaderData,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig,
                           ContextLogger contextLogger,
                           SchemaValidator schemaValidator,
                           WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient,
                           MessageClientRx messageClientRx,
                           RedisClient redisClient,
                           SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig,
                           WvAccessControls wvAccessControls,
                           ModuleContext moduleContext) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                worldviewMetricRegistry, messageClient, messageClientRx, redisClient, solutionClient,
                wvFactGenerationConfig, wvAccessControls, moduleContext, null);
    }

    protected BaseS3Client(Vertx vertx,
                           DnpHeaderData dnpHeaderData,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig,
                           ContextLogger contextLogger,
                           SchemaValidator schemaValidator,
                           WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient,
                           MessageClientRx messageClientRx,
                           RedisClient redisClient,
                           SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig,
                           WvAccessControls wvAccessControls,
                           ModuleContext moduleContext,
                           EventClientRx eventClientRx) {
        super(contextLogger, dnpHeaderData, schemaValidator, wvAccessControls, worldviewMetricRegistry, redisClient,
                solutionClient, eventClientRx);
        this.vertx = vertx;
        this.s3Configuration = clientConfig.getS3Configuration();
        this.s3Client = s3Client;
        this.s3AsyncClient = s3AsyncClient;
        this.messageClient = messageClient;
        this.messageClientRx = messageClientRx;
        this.redisClient = redisClient;
        this.moduleContext = moduleContext;

        this.isLinkingOn = wvAccessControls.isLinkingOn();
        this.linkingOffObjectTypes = wvAccessControls.getLinkingOffObjectTypes();
        this.isAccessControlsDisabled = wvAccessControls.isAccessControlsDisabled();
        this.wvFactGenerationConfig = wvFactGenerationConfig;
        this.tokenClient = wvAccessControls.getTokenClient();

        this.writeRequestProcessorChain = new WriteRequestProcessorChain(contextLogger);

        this.presigner = S3Presigner.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .region(clientConfig.getRegion())
                .build();

        Try.run(this::initialize)
                .onFailure(e -> contextLogger.error("Failed to initialize s3 instance", e))
                .orElseThrow(e -> new RuntimeException("Failed to initialize S3", e));
        enableS3BackwardCompatibility = MapUtils
                .getBoolean(moduleContext.getConfigMap(), "enableS3BackwardCompatibility", true);
        contextLogger.debug("EnableS3BackwardCompatibility: " + enableS3BackwardCompatibility);
    }

    protected BaseS3Client(Vertx vertx, DnpHeaderData dnpHeaderData, S3Client s3Client, S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig, ContextLogger contextLogger,
                           SchemaValidator schemaValidator, WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient, RedisClient redisClient, SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig, WvAccessControls wvAccessControls,
                           ModuleContext moduleContext) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                worldviewMetricRegistry, messageClient, null, redisClient, solutionClient, wvFactGenerationConfig,
                wvAccessControls, moduleContext);
    }

    protected BaseS3Client(Vertx vertx, DnpHeaderData dnpHeaderData, S3Client s3Client, S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig, ContextLogger contextLogger,
                           SchemaValidator schemaValidator, WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClientRx messageClientRx, RedisClient redisClient, SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig, WvAccessControls wvAccessControls,
                           ModuleContext moduleContext, EventClientRx eventClientRx) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, schemaValidator,
                worldviewMetricRegistry, null, messageClientRx, redisClient, solutionClient, wvFactGenerationConfig,
                wvAccessControls, moduleContext, eventClientRx);
    }

    private void initialize() throws WvConfigException {

        if (isNull(s3Configuration)) {
            throw new NullPointerException("s3Configuration is null");
        }

        Try.run(() -> parseBuckets(s3Configuration))
                .orElseThrow(throwable -> new WvConfigException("Could not parse buckets for S3 client.", throwable));

        if (contextLogger.isTraceEnabled()) {
            s3TypeToBucketMap.forEach((cat, buckets) ->
                    buckets.forEach(bucket ->
                            contextLogger.trace("Category: {} , Bucket: {} => {}",
                                    cat.getSimpleName(), bucket, bucketMap.get(bucket))));
        }

        String archiveBucket = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .map(S3BucketConfiguration::getBucketName)
                .findAny()
                .orElse(null);

        if (!isEmpty(archiveBucket)) {
            contextLogger.debug("Archiving is configured to use bucket " + archiveBucket);
        } else {
            contextLogger.debug("S3 archiving is not configured");
        }

        for (Class<? extends IS3Category> c : S3_BUCKET_TYPE_CLASSES) {
            if (!s3TypeToBucketMap.containsKey(c)) {
                throw new WvConfigException("S3CategoryToBucketMap must define a mapping for " + c);
            }
        }

        for (String bucketName : s3TypeToBucketMap.values().stream()
                .flatMap(List::stream)
                .collect(Collectors.toList())) {
            if (!bucketMap.containsKey(bucketName)) {
                throw new WvConfigException("Unknown bucket: " + bucketName);
            }
        }

        defaultBucketName = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getDefaultBucket)
                .findAny()
                .map(S3BucketConfiguration::getBucket).orElse("");

        String archiveBucketName = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .findAny()
                .map(S3BucketConfiguration::getBucket)
                .orElse(null);

        List<String> bucketNameStrings = bucketMap.values().stream()
                .map(s3BucketConfiguration ->
                        s3BucketConfiguration.getBucketName() + ":" + s3BucketConfiguration.getBucket())
                .collect(Collectors.toList());
    }

    private void parseBuckets(S3Configuration s3Configuration) throws WvConfigException {
        int numberOfDefaultBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getDefaultBucket).count();

        if (numberOfDefaultBuckets == 0) {
            throw new WvConfigException("One default s3 bucket must be configured");
        } else if (numberOfDefaultBuckets > 1) {
            throw new WvConfigException("Only one default s3 bucket must be configured");
        }

        int numberOfArchiveBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getArchiveBucket).count();

        if (numberOfArchiveBuckets == 0) {
            throw new WvConfigException("One archive s3 bucket must be configured");
        } else if (numberOfArchiveBuckets > 1) {
            throw new WvConfigException("Only one archive s3 bucket must be configured");
        }

        if (s3Configuration.getConfiguredBuckets().stream()
                .map(S3BucketConfiguration::getBucket).anyMatch(StringUtils::isEmpty)) {
            throw new WvConfigException("Bucket cannot be null");
        }

        bucketMap = s3Configuration.getConfiguredBuckets().stream()
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketName, Function.identity()));
        s3TypeToBucketMap = getBucketNamesForS3TypeMap();

        // Potentially local vars
        Boolean failOnClassNotMapped = s3Configuration.getFailOnClassNotMapped();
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


    private Map<Class<? extends IS3Category>, List<String>> getS3TypeToBucketMap() {
        return s3TypeToBucketMap;
    }

    private Map<String, S3BucketConfiguration> getBucketMap() {
        return bucketMap;
    }

    private String getBucketOrDefault(String bucketName) {
        return isEmpty(bucketName) ? defaultBucketName : bucketName;
    }

    public String getDefaultBucketName() {
        return defaultBucketName;
    }

    protected boolean isVersioningSupported(S3TypeEnum s3TypeEnum) {
        return S3_ENUM_TYPES_WITH_VERSIONING.contains(s3TypeEnum);
    }

    /**
     * Get the bucket for the given type.
     *
     * @param bucketType - Bucket type
     * @return Bucket name on success; empty string otherwise
     */
    public String getBucketByType(Class<? extends IS3Category> bucketType) {
        return this.getS3TypeToBucketMap()
                .getOrDefault(bucketType, Lists.newArrayList())
                .stream()
                .map(bucketName -> getBucketMap().getOrDefault(bucketName, null))
                .filter(Objects::nonNull)
                .map(S3BucketConfiguration::getBucket)
                .findFirst()
                .orElse("");
    }

    /**
     * Overloaded method that wraps its "sibling", by converting the Enum to the BucketType classes.
     *
     * @param s3TypeEnum :
     * @return bucket name
     */
    public String getBucketByType(S3TypeEnum s3TypeEnum) {
        switch (s3TypeEnum) {
            case EPHEMERAL:
                return getBucketByType(EphemeralS3.class);
            case STATIC:
                return getBucketByType(StaticS3.class);
            case TRANSFER:
                return getBucketByType(TransferS3.class);
            case QUARANTINE:
                return getBucketByType(QuarantineS3.class);
            case DYNAMIC:
                return getBucketByType(DynamicS3.class);
            default:
                // For now we'll return the Dynamic type for default.
                return getBucketByType(DynamicS3.class);
        }
    }


    /**
     * Internal method for head object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @return Maybe of HeadObjectResponse
     */
    protected Maybe<HeadObjectResponse> headObjectInternal(
            S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        // build the head object request
        HeadObjectRequest.Builder builder = HeadObjectRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative));

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        // using a sync client as async client takes longer to respond and eventually times out
        // since it is a blocking call, executing it with a different thread
        return vertx.rxExecuteBlocking(promise ->
                Try.of(() -> s3Client.headObject(builder.build()))
                        .onSuccess((Consumer<HeadObjectResponse>) promise::complete)
                        .onFailure(promise::fail))
                .map(o -> (HeadObjectResponse) o)
                .onErrorResumeNext(ex -> {
                    return fallbackWithExceptionHandling(ex, keyRelative,
                            () -> headObjectInternal(s3TypeEnum, keyRelative, versionId),
                            () -> Maybe.error(ex),
                            Maybe.class);
                });
    }

    /**
     * Internal method for head object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return Maybe of HeadObjectResponse
     */
    protected Maybe<HeadObjectResponse> headObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return headObjectInternal(s3TypeEnum, keyRelative, null);
    }

    /**
     * Internal method for getting the object as input stream
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return Maybe of ResponseInputStream GetObjectResponse
     */
    protected Maybe<ResponseInputStream<GetObjectResponse>> getObjectAsInputStreamInternal(
            S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        // build the get object request
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative));

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        // using a sync client to get the input stream of the object (stream not available in async client)
        // since it is a blocking call, executing it with a different thread
        return vertx.rxExecuteBlocking(promise ->
                Try.of(() -> s3Client.getObject(builder.build()))
                        .onSuccess((Consumer<ResponseInputStream<GetObjectResponse>>) promise::complete)
                        .onFailure(promise::fail))
                .map(o -> (ResponseInputStream<GetObjectResponse>) o);
    }

    /**
     * Internal method for putting the object as input stream
     *
     * @param s3TypeEnum    s3TypeEnum
     * @param keyRelative   keyRelative
     * @param inputStream   inputStream of the object
     * @param contentLength contentLength of the object
     * @param metadata      metadata to be added to the object (the input stream passed can already have some metadata)
     *                      This will overwrite or add to the existing metadata (Pass null if no changes are needed)
     * @return Maybe of PutObjectResponse
     */
    protected Maybe<PutObjectResponse> putObjectAsInputStreamInternal(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                      InputStream inputStream, long contentLength,
                                                                      Map<String, String> metadata) {
        //To ensure, new s3 object always gets stored on s3 path - partitioned by ownerId
        if (enableS3BackwardCompatibility) {
            s3FileToBeCheckedOnOldPath.remove(keyRelative);
        }

        contextLogger.info("putObjectAsInputStreamInternal() destKey is {}", generateKey(s3TypeEnum, keyRelative));
        contextLogger.info("putObjectAsInputStreamInternal() s3Type is {}", s3TypeEnum.toString());
        // build the put object request
        PutObjectRequest.Builder putObjectRequestBuilder = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative));

        // if metadata is provided, add to request
        if (metadata != null && metadata.size() > 0) {
            putObjectRequestBuilder.metadata(convertMetadataKeysToSnakeCase(metadata));
        }

        // using a sync client to get the input stream of the object (stream not available in async client)
        // since it is a blocking call, executing it with a different thread
        return vertx.rxExecuteBlocking(promise ->
                Try.of(() -> s3Client.putObject(putObjectRequestBuilder.build(),
                        RequestBody.fromInputStream(inputStream, contentLength)))
                        .onSuccess(putObjectResponse -> {
                            Try.run(() -> {
                                inputStream.close();
                            }).andFinally(() -> {
                                promise.complete(putObjectResponse);
                            }).get();
                        })
                        .onFailure(promise::fail))
                .map(o -> (PutObjectResponse) o);
    }

    /**
     * This is helper function to putObjectAsInputStreamInternal
     *
     * @param s3TypeEnum    s3TypeEnum
     * @param keyRelative   keyRelative
     * @param inputStream   inputStream of the object
     * @param contentLength contentLength of the object
     * @param metadata      metadata to be added to the object (the input stream passed can already have some metadata)
     *                      This will overwrite or add to the existing metadata (Pass null if no changes are needed)
     * @param isModeledObject tells whether object is modeled or unmodeled
     * @param sourcePresignedUrl     sourcePresignedUrl
     * @param destinationS3Type      destinationS3Type
     * @param destinationKeyRelative destinationKeyRelative
     * @param processNetworkId processNetworkId
     * @return Maybe of PutObjectResponse
     */
    private Maybe<PutObjectResponse> putObjectAsInputStreamInternal(S3TypeEnum s3TypeEnum,
                                                                            String keyRelative,
                                                                            InputStream inputStream,
                                                                            long contentLength,
                                                                            Map<String, String> metadata,
                                                                            boolean isModeledObject,
                                                                            String sourcePresignedUrl,
                                                                            S3TypeEnum destinationS3Type,
                                                                            String destinationKeyRelative,
                                                                            String processNetworkId) {
        if (enableS3BackwardCompatibility) {
            s3FileToBeCheckedOnOldPath.remove(keyRelative);
        }

        if (isModeledObject) {
            return uploadModeledObjectAsInputStreamInternal(inputStream,
                    getBucketByType(s3TypeEnum),
                    generateKey(s3TypeEnum, keyRelative), sourcePresignedUrl, destinationS3Type,
                    destinationKeyRelative, processNetworkId).toMaybe();
        }
        return putObjectAsInputStreamInternal(destinationS3Type, destinationKeyRelative,
                inputStream, contentLength, metadata);
    }

    /**
     * Sending Modelled object to S3 bucket
     *
     * @param inputStream            inputStream
     * @param bucketName             bucketName
     * @param objectKey              objectKey
     * @param sourcePresignedUrl     sourcePresignedUrl
     * @param destinationS3Type      destinationS3Type
     * @param destinationKeyRelative destinationKeyRelative
     * @param processNetworkId processNetworkId as param
     * @return PutObjectResponse after inserting object in S3
     */
    private Single<PutObjectResponse> uploadModeledObjectAsInputStreamInternal(
            InputStream inputStream,
            String bucketName,
            String objectKey,
            String sourcePresignedUrl,
            S3TypeEnum destinationS3Type,
            String destinationKeyRelative,
            String processNetworkId) {
        HashMap<String, String> metadata = new HashMap<>();
        List<CompletedPart> completedParts = new ArrayList<>();
        AtomicReference<String> uploadId = new AtomicReference<>("");
        final int[] partNumber = {1};
        var initiateRequest = CreateMultipartUploadRequest
                .builder()
                .bucket(bucketName)
                .key(objectKey)
                .build();
        var completableFuturePutObjectResponse = s3AsyncClient
                .createMultipartUpload(initiateRequest);
        return ScheduledRxUtils.singleFromFuture(completableFuturePutObjectResponse)
                .map((multipartUploadResponse) -> {
                    ByteArrayOutputStream modifiedDataBuffer;
                    try {
                        uploadId.set(multipartUploadResponse.uploadId());
                        contextLogger.debug("received multipart response with uploadId : {}", uploadId);
                        var factory = new JsonFactory();
                        var jsonParser = factory.createParser(inputStream);
                        var nestingLevel = Long.valueOf(0);
                        boolean[] isDataNodePresent = new boolean[]{false};
                        var prevFieldName = "";
                        modifiedDataBuffer = new ByteArrayOutputStream();
                        var jsonGenerator = factory.createGenerator(modifiedDataBuffer);
                        Set<String> validMetadataFields = new HashSet<String>(
                                List.of(OWNER_ID,
                                        CONTEXTUAL_OWNER_ID,
                                        PARTNER_NETWORK_NODE_ID,
                                        PROCESS_NETWORK_ID,
                                        SCHEMA_ID,
                                        SCHEMA_VERSION,
                                        LAST_UPDATED_BY_USER_ID,
                                        LAST_UPDATED_DATE_TIME,
                                        CREATION_DATE_TIME,
                                        CREATED_BY_USER_ID,
                                        OBJECT_TYPE,
                                        ID));
                        iterateJsonParser(jsonParser, jsonGenerator, nestingLevel,
                                isDataNodePresent, modifiedDataBuffer, prevFieldName,
                                metadata, bucketName, objectKey, partNumber, completedParts,
                                uploadId, processNetworkId, validMetadataFields);
                        if (!isDataNodePresent[0]) {
                            metadata.clear();
                        }
                        jsonGenerator.flush();
                        jsonGenerator.close();

                        jsonParser.close();
                        inputStream.close();

                    } catch (IOException e) {
                        contextLogger
                                .error("CopyPresignedUrl: failed to insert inputstream"
                                        + " as a modeled object as it is an unmodeled");
                        throw new InternalException("This is un modelled object");
                    }
                    return modifiedDataBuffer;
                }).flatMap(modifiedDataBuffer -> {

                    var uploadRequest = UploadPartRequest.builder()
                            .bucket(bucketName)
                            .key(objectKey)
                            .uploadId(uploadId.get())
                            .partNumber(partNumber[0])
                            .build();

                    var uploadPartResponse = s3AsyncClient.uploadPart(uploadRequest,
                            AsyncRequestBody.fromString(modifiedDataBuffer.toString()));
                    return ScheduledRxUtils.singleFromFuture(uploadPartResponse);
                }).flatMap(uploadPartResponse -> {
                    contextLogger.debug("CopyPresignedUrl: uploadPartResponse {}", uploadPartResponse);
                    completedParts.add(CompletedPart.builder()
                            .partNumber(partNumber[0])
                            .eTag(uploadPartResponse.eTag())
                            .build());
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
                    contextLogger.debug("CopyPresignedUrl: completeMultipartUploadResponse {}",
                            completeMultipartUploadResponse);
                    metadata.put(OWNER_ID, ownerId);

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

                    HashMap<String, String> metadataWithSchemaPrefix = new HashMap<String, String>();

                    metadata.keySet().forEach((key) -> {
                        if (!INTERNALLY_POPULATED_METADATA_FIELDS.contains(key)) {
                            metadataWithSchemaPrefix
                                    .put(SCHEMA_PREFIX + key, metadata.get(key));
                        } else {
                            metadataWithSchemaPrefix.put(key, metadata.get(key));
                        }
                    });

                    var copyObjectRequest = CopyObjectRequest
                            .builder()
                            .copySource(bucketName + "/" + objectKey)
                            .destinationBucket(bucketName)
                            .destinationKey(objectKey)
                            .metadata(convertMetadataKeysToSnakeCase(metadataWithSchemaPrefix))
                            .metadataDirective(MetadataDirective.REPLACE)
                            .build();

                    var putObjectResponseCompletableFuture = s3AsyncClient
                            .copyObject(copyObjectRequest)
                            .thenApply((response) -> {
                                contextLogger.debug("CopyPresignedUrl: inserted metadata in S3 {}",metadata);
                                return putObjectResponse;
                            });
                    return ScheduledRxUtils.singleFromFuture(putObjectResponseCompletableFuture);
                }).onErrorResumeNext((error) -> {
                    contextLogger
                            .debug("CopyPresignedUrl: fetching inputstream from S3 to insert as unmodeled object");
                    return copyPresignedUrlObjectInternal(sourcePresignedUrl,
                            destinationS3Type, destinationKeyRelative, false, processNetworkId);
                });
    }

    private void iterateJsonParserHelperToSetMetaData(String key, String value,
                                                      JsonParser jsonParser,
                                                      JsonGenerator jsonGenerator,
                                                      HashMap<String, String> metadata)
            throws IOException {
        jsonParser.nextToken();
        jsonGenerator.writeFieldName(key);
        jsonGenerator.writeString(value);
        metadata.put(key, value);
    }

    /**
     * This function iterated through jsonParser and gives value to jsonGenerator to insert inside S3.
     *
     * @param jsonParser         jsonparser that needs to be parsed
     * @param jsonGenerator      jsongenrator that has the parsed value
     * @param nestingLevel       level is json
     * @param isDataNodePresent  presence of data node at first level
     * @param modifiedDataBuffer target buffer of jsonGenerator
     * @param prevFieldName      previous field name which was seen in json
     * @param metadata           metadata of new S3 object
     * @param bucketName         bucketname of s3 where data is stored
     * @param objectKey          objectKey of s3 where data is stored
     * @param partNumber         current part number out of completedparts
     * @param completedParts     total parts it took for S3 object
     * @param uploadId           uploadId of S3 object to identify s3
     * @param processNetworkId processNetworkId
     * @throws IOException throws IO exception if could not read value from S3
     */
    private void iterateJsonParser(JsonParser jsonParser, JsonGenerator jsonGenerator,
                                   Long nestingLevel, boolean[] isDataNodePresent,
                                   ByteArrayOutputStream modifiedDataBuffer, String prevFieldName,
                                   HashMap<String, String> metadata,
                                   String bucketName, String objectKey, int[] partNumber,
                                   List<CompletedPart> completedParts,
                                   AtomicReference<String> uploadId,
                                   String processNetworkId, Set<String> validMetadataFields)
            throws IOException {

        while (jsonParser != null && jsonParser.nextToken() != null) {

            if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && OWNER_ID.equals(jsonParser.getCurrentName())) {
                iterateJsonParserHelperToSetMetaData(OWNER_ID, ownerId, jsonParser, jsonGenerator,
                        metadata);
            } else if (jsonParser.getCurrentToken() == JsonToken.FIELD_NAME
                    && PROCESS_NETWORK_ID.equals(jsonParser.getCurrentName())
                    && processNetworkId != null) {
                iterateJsonParserHelperToSetMetaData(PROCESS_NETWORK_ID, processNetworkId,
                        jsonParser, jsonGenerator, metadata);
            } else {
                jsonGenerator.copyCurrentEvent(jsonParser);
                jsonGenerator.flush();
                if (jsonParser.getCurrentToken() == JsonToken.START_OBJECT
                        || jsonParser.getCurrentToken() == JsonToken.END_OBJECT
                        || jsonParser.getCurrentToken() == JsonToken.START_ARRAY
                        || jsonParser.getCurrentToken() == JsonToken.END_ARRAY) {
                    continue;
                }
                var fieldName = jsonParser.getCurrentName();
                if (DATA_NODE.equals(fieldName)) {
                    isDataNodePresent[0] = true;
                }
                jsonParser.nextToken();
                jsonGenerator.copyCurrentEvent(jsonParser);
                var value = jsonParser.getValueAsString();
                if (validMetadataFields.contains(fieldName)) {
                    metadata.put(fieldName, value);
                }
            }

            jsonGenerator.flush();


            if (modifiedDataBuffer.size() >= SIZE_5_MB) {

                var uploadRequest = UploadPartRequest.builder()
                        .bucket(bucketName)
                        .key(objectKey)
                        .uploadId(uploadId.get())
                        .partNumber(partNumber[0])
                        .build();

                var finalNestingLevel = nestingLevel;
                var finalIsDataNodePresent = isDataNodePresent;
                var finalPrevFieldName = prevFieldName;
                s3AsyncClient.uploadPart(uploadRequest,
                        AsyncRequestBody.fromBytes(modifiedDataBuffer.toByteArray()))
                        .thenApplyAsync((uploadPartResponse -> {
                            contextLogger
                                    .debug("Upload response after inserting modified buffer : {}",
                                            uploadPartResponse.toString());
                            modifiedDataBuffer.reset();
                            completedParts.add(CompletedPart.builder()
                                    .partNumber(partNumber[0])
                                    .eTag(uploadPartResponse.eTag())
                                    .build());
                            try {
                                iterateJsonParser(jsonParser, jsonGenerator, finalNestingLevel,
                                        finalIsDataNodePresent, modifiedDataBuffer,
                                        finalPrevFieldName,
                                        metadata, bucketName, objectKey, partNumber, completedParts,
                                        uploadId, processNetworkId, validMetadataFields);
                            } catch (IOException e) {
                                contextLogger
                                        .error("CopyPresignedUrl: Couldn't parser json for modeled object");
                                throw new InternalException("Json from S3 couldn't be parsed", e);
                            }
                            return Optional.empty();
                        }));

                return;
            }

        }
    }

    /**
     * Internal method to genarate a presigned url to get an object
     *
     * @param request S3PresignedToGetRequest
     * @return presigned url
     */
    protected Single<String> presignedUrlToGetInternal(S3PresignedToGetRequest request) {
        S3TypeEnum s3TypeEnum = request.getS3Type();
        String keyRelative = request.getKeyRelative();
        String versionId = request.getVersionId();
        int signatureValidityInMins = request.getSignatureValidityInMins();
        String customFilenameForDownload = request.getCustomFilenameForDownload();
        S3PresignedUrlParams urlParams = request.getUrlParams();

        final String bucket = this.getBucketByType(s3TypeEnum);

        return doesObjectExistInternal(s3TypeEnum, keyRelative, versionId)
                .flatMap(existed -> {
                    if (existed) {
                        return Single.fromCallable(() -> {
                            GetObjectRequest.Builder getObjectRequestBuilder =
                                    GetObjectRequest.builder()
                                            .bucket(bucket)
                                            .key(this.generateKey(s3TypeEnum, keyRelative));

                            if (StringUtils.isNotEmpty(versionId)) {
                                getObjectRequestBuilder.versionId(versionId);
                            }

                            // if a custom filename is set in the S3Options, add it to the request builder
                            if (!isNull(customFilenameForDownload) && !isEmpty(customFilenameForDownload)) {
                                // 1. To encode the filename to handle character sets other than alphanumeric
                                // 2. URL Encoder converts space by plus, so we need to replace it back with space
                                // so decode happens properly
                                String encodedCustomFilenameForDownload = URLEncoder.encode(customFilenameForDownload,
                                        UTF_8).replaceAll("\\+", "%20");
                                // To let browser know about filename is UTF 8 encoded, specifically for Safari and IE
                                getObjectRequestBuilder.responseContentDisposition("attachment; filename*=utf-8''"
                                        + encodedCustomFilenameForDownload);
                            }

                            // add url parameters if any
                            if (Objects.nonNull(urlParams)) {
                                // Content-Disposition
                                String contentDisposition = urlParams.getContentDisposition();
                                if (StringUtils.isNotEmpty(contentDisposition)) {
                                    getObjectRequestBuilder.responseContentDisposition(contentDisposition);
                                }

                                // Content-Type
                                String contentType = urlParams.getContentType();
                                if (StringUtils.isNotEmpty(contentType)) {
                                    getObjectRequestBuilder.responseContentType(contentType);
                                }
                            }

                            // Create a GetObjectPresignRequest to specify the signature duration
                            GetObjectPresignRequest getObjectPresignRequest =
                                    GetObjectPresignRequest.builder()
                                            .signatureDuration(Duration.ofMinutes(signatureValidityInMins))
                                            .getObjectRequest(getObjectRequestBuilder.build())
                                            .build();

                            PresignedGetObjectRequest presignedRequest =
                                    presigner.presignGetObject(getObjectPresignRequest);

                            return presignedRequest.url().toURI().toString();
                        });
                    } else {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                });
    }

    /**
     * Internal method to generate a presigned url to put an object
     *
     * @param request   S3PresignedToPutRequest
     * @param enableSSE boolean flag to indicate if Server Side Encryption should be enabled or not
     * @return presigned url
     */
    protected Single<String> presignedUrlToPutInternal(S3PresignedToPutRequest request, boolean enableSSE) {
        S3TypeEnum s3TypeEnum = request.getS3Type();
        String keyRelative = request.getKeyRelative();
        int signatureDurationInMinutes = request.getSignatureValidityInMins();
        S3PresignedUrlParams urlParams = request.getUrlParams();

        final String bucket = this.getBucketByType(s3TypeEnum);
        final String fullKey = this.generateKey(s3TypeEnum, keyRelative);

        return doesObjectExistInternal(s3TypeEnum, keyRelative, null)
                .flatMap(exists -> {
                    if (!exists) {
                        return Single.fromCallable(() -> {
                            PutObjectRequest.Builder putObjectRequestBuilder =
                                    PutObjectRequest.builder()
                                            .bucket(bucket)
                                            .key(fullKey);

                            // enable server side encryption
                            if (enableSSE) {
                                putObjectRequestBuilder.serverSideEncryption(ServerSideEncryption.AES256);
                            }

                            // add url parameters if any
                            if (Objects.nonNull(urlParams)) {
                                // Content-Disposition
                                String contentDisposition = urlParams.getContentDisposition();
                                if (StringUtils.isNotEmpty(contentDisposition)) {
                                    putObjectRequestBuilder.contentDisposition(contentDisposition);
                                }

                                // Content-Type
                                String contentType = urlParams.getContentType();
                                if (StringUtils.isNotEmpty(contentType)) {
                                    putObjectRequestBuilder.contentType(contentType);
                                }
                            }

                            // Create a PutObjectPresignRequest to specify the signature duration
                            PutObjectPresignRequest putObjectPresignRequest =
                                    PutObjectPresignRequest.builder()
                                            .signatureDuration(Duration.ofMinutes(signatureDurationInMinutes))
                                            .putObjectRequest(putObjectRequestBuilder.build())
                                            .build();

                            PresignedPutObjectRequest presignedRequest =
                                    presigner.presignPutObject(putObjectPresignRequest);

                            return presignedRequest.url().toURI().toString();
                        });
                    } else {
                        return Single.error(new NotFoundException(
                                String.format("Cannot generate a presigned URL to put the object since the bucket %s, "
                                        + "key %s already exists", bucket, keyRelative)));
                    }
                });
    }

    /**
     * An internal implementation to copy an object from source to destination
     *
     * @param sourceS3Type           sourceS3Type
     * @param sourceKeyRelative      sourceKeyRelative
     * @param sourceVersionId        sourceVersionId
     * @param destinationS3Type      destinationS3Type
     * @param destinationKeyRelative destinationKeyRelative
     * @return PutObjectResponse
     */
    protected Single<PutObjectResponse> copyObjectInternal(
            S3TypeEnum sourceS3Type, String sourceKeyRelative, String sourceVersionId,
            S3TypeEnum destinationS3Type, String destinationKeyRelative) {

        // copy the source object to destination
        // 1. get the source object's content length
        // 2. get the source object as input stream
        // 3. "put" to the destination
        return headObjectInternal(sourceS3Type, sourceKeyRelative, sourceVersionId)
                .flatMap(headObjectResponse -> {
                    return getObjectAsInputStreamInternal(sourceS3Type, sourceKeyRelative, sourceVersionId)
                            .map(objectResponseResponseInputStream -> {
                                return Pair.of(objectResponseResponseInputStream, headObjectResponse);
                            });
                })
                .flatMap(pair -> {
                    ResponseInputStream<GetObjectResponse> sourceObjectInputStream = pair.getLeft();
                    Map<String, String> metadata = pair.getRight().metadata();
                    long sourceObjectContentLength = pair.getRight().contentLength();
                    return putObjectAsInputStreamInternal(destinationS3Type, destinationKeyRelative,
                            sourceObjectInputStream, sourceObjectContentLength, metadata)
                            .map(putObjectResponse -> putObjectResponse);
                }).toSingle();
    }


    /**
     * An internal implementation to copy a source pre-signed object to destination
     *
     * @param sourcePresignedUrl     sourcePresignedUrl
     * @param destinationS3Type      destinationS3Type
     * @param destinationKeyRelative destinationKeyRelative
     * @param isObjectModeled tells whether object is modeled or unmodeled
     * @param processNetworkId processNetworkId
     * @return PutObjectResponse s3 response after insertion
     */
    protected Single<PutObjectResponse> copyPresignedUrlObjectInternal(
            String sourcePresignedUrl,
            S3TypeEnum destinationS3Type,
            String destinationKeyRelative,
            boolean isObjectModeled,
            String processNetworkId) {

        return Single.fromCallable(
                () -> HttpRequest.newBuilder().uri(new URI(sourcePresignedUrl)).GET().build())
                .flatMap((request) -> {
                    var completableFutureResponse = HttpClient.newBuilder().build()
                            .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());

                    return ScheduledRxUtils.singleFromFuture(completableFutureResponse);
                }).flatMap(httpResponse -> {

                    int statusCode = httpResponse.statusCode();
                    if (statusCode != 200) {
                        String body = IOUtils.toString(httpResponse.body(), StandardCharsets.UTF_8);
                        String message =
                                String.format(
                                        "Got back status %s when attempted to read the pre-signed url object."
                                                + " Message - %s", statusCode, body);
                        return Single.error(new BadRequestException(message));
                    }

                    // get the content length from the response header
                    Optional<String> contentLengthInStr = httpResponse.headers()
                            .firstValue("Content-Length");
                    long contentLength = Long.parseLong(contentLengthInStr.orElse("0"));

                    // set the ownerId in the metadata
                    Map<String, String> metadata = new HashMap<>();
                    return putObjectAsInputStreamInternal(destinationS3Type,
                            destinationKeyRelative,
                            httpResponse.body(), contentLength,
                            convertMetadataKeysToSnakeCase(metadata),
                            isObjectModeled, sourcePresignedUrl, destinationS3Type,
                            destinationKeyRelative,
                            processNetworkId).toSingle();

                });
    }

    /**
     * Generates Full S3 Path/Key
     *
     * @param s3TypeEnum  Bucket Compartment Type
     * @param keyRelative Suffix
     * @return String representation of S3 key path
     */
    protected String generateKey(S3TypeEnum s3TypeEnum, String keyRelative, Boolean isCacheKey) {
        List<String> s3PathComponents;
        if (!application.equals(MPF_SYSTEM_NAME)) {
            s3PathComponents = new ArrayList<>(
                    List.of(s3TypeEnum.toString().toLowerCase(),
                            dataspace,
                            application));
            //In case of cache key - OwnerId must be part of key.
            //In case of s3 key, OwnerId should be added conditionally.
            if (isCacheKey || !s3FileToBeCheckedOnOldPath.containsKey(keyRelative)) {
                s3PathComponents.add(PARTITION_BY_OWNER_ID + ownerId);
            }

            if (StringUtils.isNotEmpty(keyRelative)) {
                s3PathComponents.add(keyRelative);
            }
        } else {
            s3PathComponents = generateMpfKey(keyRelative);
        }

        String delimiter = "/";
        String s3Path = String.join(delimiter, s3PathComponents);
        contextLogger.info("GenerateKey - s3Path : {}", s3Path);
        return s3Path;
    }

    protected String generateKey(S3TypeEnum s3TypeEnum, String keyRelative) {
        return this.generateKey(s3TypeEnum, keyRelative, false);
    }

    /**
     * Generate MPF specific key for when MPF is using the WV s3 client for s3 ops
     *
     * @param keyRelative   Relative key (s3Message key without "mpf-system" prefix
     * @return  List of strings with mpf-system prefix and messageKey
     */
    private List<String> generateMpfKey(String keyRelative) {
        contextLogger.info("generateMpfKey() from key relative {}", keyRelative);
        return List.of(application, keyRelative);
    }

    /**
     * Generates Full S3 Path/Key
     *
     * @param s3TypeEnum  Bucket Compartment Type
     * @param keyRelative Suffix
     * @return String representation of S3 key path
     */
    protected String generateKeyForTargetApplication(S3TypeEnum s3TypeEnum,
                                                     String keyRelative,
                                                     String targetApplication) {
        // Here is where the dataspace, appName and ownerId come from.
        // When we save/ read from S3
        ArrayList<String> s3PathComponents = new ArrayList<>(
                List.of(s3TypeEnum.toString().toLowerCase(),
                        dataspace,
                        targetApplication));

        s3PathComponents.add(PARTITION_BY_OWNER_ID + ownerId);


        if (StringUtils.isNotEmpty(keyRelative)) {
            s3PathComponents.add(keyRelative);
        }

        String delimiter = "/";
        String s3Path = String.join(delimiter, s3PathComponents);
        contextLogger.debug("GenerateKey - s3Path : {}", s3Path);
        return s3Path;
    }

    protected Single<String> getPresignedUrlInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int signatureDurationInMinutes,
            S3Options s3Options) {
        final String bucket = this.getBucketByType(s3TypeEnum);

        return doesObjectExistInternal(s3TypeEnum, keyRelative, null)
                .flatMap(existed -> {
                    if (existed) {
                        return Single.fromCallable(() -> {
                            GetObjectRequest.Builder getObjectRequestBuilder =
                                    GetObjectRequest.builder()
                                            .bucket(bucket)
                                            .key(this.generateKey(s3TypeEnum, keyRelative));

                            // if a custom filename is set in the S3Options, add it to the request builder
                            if (!isNull(s3Options) && !isEmpty(s3Options.getCustomFilenameForDownload())) {
                                getObjectRequestBuilder.responseContentDisposition("attachment; filename="
                                        + s3Options.getCustomFilenameForDownload());
                            }

                            // Create a GetObjectPresignRequest to specify the signature duration
                            GetObjectPresignRequest getObjectPresignRequest =
                                    GetObjectPresignRequest.builder()
                                            .signatureDuration(Duration.ofMinutes(signatureDurationInMinutes))
                                            .getObjectRequest(getObjectRequestBuilder.build())
                                            .build();

                            PresignedGetObjectRequest presignedRequest =
                                    presigner.presignGetObject(getObjectPresignRequest);

                            return presignedRequest.url().toURI().toString();
                        });
                    } else {
                        return Single.error(keyRelativeNotFoundException(keyRelative));
                    }
                });
    }

    /*
     * *
     * Internal implementation to check if object exists.
     *
     * NOTE: this should be used for all internal calls, so we aren't double dipping to get bucket or build key
     *
     * @param bucket S3 bucketName
     * @param fullKey prefix + keyRelative
     * @return Boolean
     */
    protected Single<Boolean> doesObjectExistInternal(S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {

        if (isEmpty(keyRelative)) {
            return Single.just(false);
        }

        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .range("bytes=-1")
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative));


        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        return ScheduledRxUtils
                .singleFromFuture(s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes()))
                .flatMap(response -> Single.just(true))
                .onErrorResumeNext(ex -> fallbackWithExceptionHandling(ex, keyRelative,
                        () -> doesObjectExistInternal(s3TypeEnum, keyRelative, versionId),
                        () -> {
                            if (ex instanceof NoSuchKeyException || (ex.getMessage() != null
                                    && (ex.getMessage().contains("NoSuchKeyException")
                                    || ex.getMessage().contains("The specified version does not exist")
                                    || ex.getMessage().contains("Invalid version id specified")))
                            ) {
                                return Single.just(false);
                            } else {
                                return Single.error(ex);
                            }
                        },
                        Single.class));
    }

    protected Single<Boolean> doesObjectExistInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return doesObjectExistInternal(s3TypeEnum, keyRelative, null);
    }

    protected Boolean doesObjectExistBlocking(S3TypeEnum s3TypeEnum, String fullKey) {
        return ScheduledRxUtils.tryFromSingle(doesObjectExistInternal(s3TypeEnum, fullKey, null))
                .orElseThrow(RuntimeException::new);
    }

    protected Single<Map<String, String>> getObjectMetadata(String bucket, String fullKey, String versionId) {
        if (!isEmpty(fullKey)) {
            GetObjectRequest.Builder builder = GetObjectRequest.builder()
                    .range("bytes=-1")
                    .bucket(bucket)
                    .key(fullKey);

            if (StringUtils.isNotEmpty(versionId)) {
                builder.versionId(versionId);
            }

            return ScheduledRxUtils
                    .singleFromFuture(s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes()))
                    .doOnError(ex -> contextLogger.error(ex.getMessage()))
                    .map(response -> response.response().metadata())
                    .map(this::convertMetadataKeysToCamelCase)
                    .map(this::removeSchemaPrefixFromMetadata);
        } else {
            return Single.error(new IllegalArgumentException("keyRelative cannot be empty"));
        }
    }

    protected Single<Map<String, String>> getObjectMetadata(String bucket, String fullKey) {
        return getObjectMetadata(bucket, fullKey, null);
    }

    protected Single<Map<String, String>> getObjectMetadata(S3TypeEnum s3Type, String keyRelative, String versionId) {
        return getObjectMetadata(getBucketByType(s3Type), generateKey(s3Type, keyRelative), versionId);
    }

    protected Single<Map<String, String>> getObjectMetadata(S3TypeEnum s3Type, String keyRelative) {
        return getObjectMetadata(getBucketByType(s3Type), generateKey(s3Type, keyRelative), null);
    }

    protected String getCacheKey(S3TypeEnum s3TypeEnum, String keyRelative, String version) {
        return generateKey(s3TypeEnum, keyRelative, true) + VERSION_DELIMITER + version;
    }

    protected Triple<S3TypeEnum, String, String> getS3ObjectPathComponents(String fullKeyWithVersion) {
        var keyRelative = fullKeyWithVersion.substring(
                StringUtils.ordinalIndexOf(fullKeyWithVersion, "/", 4) + 1,
                fullKeyWithVersion.lastIndexOf(VERSION_DELIMITER));
        var s3TypeEnum = S3TypeEnum.valueOf(
                fullKeyWithVersion.substring(0, fullKeyWithVersion.indexOf("/")).toUpperCase());
        var version = fullKeyWithVersion.substring(fullKeyWithVersion.lastIndexOf(VERSION_DELIMITER) + 1);
        return Triple.of(s3TypeEnum, keyRelative, version);
    }

    protected Map<String, String> getObjectMetadataBlocking(String bucket, String fullKey) {
        return ScheduledRxUtils.tryFromSingle(getObjectMetadata(bucket, fullKey, null))
                .orElseThrow(RuntimeException::new);
    }

    /**
     * Internal method to get the metadata of list of objects
     *
     * @param s3TypeEnum   s3TypeEnum
     * @param keyRelatives keyRelatives
     * @return list of S3ObjectMetadataInternal objects containing metadata information
     */
    protected Single<List<S3ObjectMetadataInternal>> getObjectsMetadata(
            S3TypeEnum s3TypeEnum,
            List<String> keyRelatives) {
        return Observable.fromIterable(keyRelatives).flatMap(keyRelative ->
                getObjectMetadataInternal(s3TypeEnum, keyRelative)
                .map(metadataMap -> new S3ObjectMetadataInternal(keyRelative, null, metadataMap, null))
                .onErrorResumeNext(e -> {
                    contextLogger.debug("Error in getting metadata for s3Type: {} ,keyRelative: {}, error: {}",
                            s3TypeEnum, keyRelative, e.getMessage(), e);
                    DnpException dnpEx;
                    if (e instanceof NoSuchKeyException || e.getMessage().contains("NoSuchKeyException")) {
                        dnpEx = keyRelativeNotFoundException(keyRelative);
                    } else {
                        dnpEx = new BadRequestException(e.getMessage(), e);
                    }
                    return Single.just(new S3ObjectMetadataInternal(keyRelative, null, null, dnpEx));
                })
                .toObservable()).toList();
    }

    protected Single<Map<String, String>> getObjectMetadataInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        return getObjectMetadata(bucket, fullKey)
                .onErrorResumeNext(ex -> fallbackWithExceptionHandling(ex, keyRelative,
                        () -> getObjectMetadataInternal(s3TypeEnum, keyRelative),
                        () -> Single.error(ex),
                        Single.class));
    }

    /**
     * To get the object-metadata with fallback to old path in case of object is stored before 23.1.0 release
     *
     * @param s3TypeEnum : S3 bucket type
     * @param keyRelative : S3 key relative
     * @param versionId : S3 object version
     * @return map of key vs its metadata
     */
    protected Single<Map<String, String>> getObjectMetadataInternal(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                    String versionId) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        return getObjectMetadata(bucket, fullKey, versionId)
                .onErrorResumeNext(ex -> fallbackWithExceptionHandling(ex, keyRelative,
                        () -> getObjectMetadataInternal(s3TypeEnum, keyRelative, versionId),
                        () -> Single.error(ex),
                        Single.class));
    }

    /**
     * Internal method to get the metadata of list of versioned objects
     *
     * @param s3TypeEnum   s3TypeEnum
     * @param keyRelatives keyRelatives
     * @param versionIds   versionIds
     * @return list of S3ObjectMetadataInternal objects containing metadata information
     */
    protected Single<List<S3ObjectMetadataInternal>> getVersionedObjectsMetadata(
            S3TypeEnum s3TypeEnum,
            List<String> keyRelatives,
            List<String> versionIds) {

        if (keyRelatives.size() != versionIds.size()) {
            contextLogger.debug("No of versionIds is not equal to the no of keyRelatives passed to getObjectsMetadata"
                    + ", no of versionIds: {}, no of keyRelatives: {}", versionIds.size(), keyRelatives.size());
        }

        List<Pair<String, String>> keyAndVersionPair = new ArrayList<>();
        IntStream.range(0, keyRelatives.size())
                .forEach(idx -> keyAndVersionPair.add(
                        Pair.of(keyRelatives.get(idx), versionIds.size() > idx ? versionIds.get(idx) : null)
                ));

        return Observable.fromIterable(keyAndVersionPair).flatMap(pair -> {
            String keyRelative = pair.getLeft();
            String versionId = pair.getRight();
            return getObjectMetadataInternal(s3TypeEnum, keyRelative, versionId)
                    .map(metadataMap -> new S3ObjectMetadataInternal(keyRelative, versionId, metadataMap, null))
                    .onErrorResumeNext(e -> {
                        contextLogger.debug("Error in getting metadata for s3Type: {} ,"
                                        + "keyRelative: {}, versionId: {}, error: {}", s3TypeEnum, keyRelative,
                                versionId, e.getMessage(), e);
                        DnpException dnpEx;
                        if (e instanceof NoSuchKeyException || e.getMessage().contains("NoSuchKeyException")) {
                            dnpEx = keyRelativeNotFoundException(keyRelative);
                        } else if (e.getMessage().contains("The specified version does not exist")) {
                            dnpEx = versionIdNotFoundException(keyRelative, versionId);
                        } else if (e.getMessage()
                                .contains("The specified method is not allowed against this resource")) {
                            dnpEx = new BadRequestException("The specified method is not allowed against this resource."
                                    + " If you are trying to delete a deleteMarker, please use deleteObject API");
                        } else {
                            dnpEx = new BadRequestException(e.getMessage(), e);
                        }
                        return Single.just(new S3ObjectMetadataInternal(keyRelative, versionId, null, dnpEx));
                    })
                    .toObservable();
        }).toList();
    }

    /**
     * get the latest versionId of an object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return latest versionId of the object
     */
    protected Single<String> getLatestVersion(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getLatestVersion(s3TypeEnum, keyRelative, null, null);
    }

    protected Single<String> getLatestVersion(S3TypeEnum s3TypeEnum, String keyRelative,
                                              String keyMarker, String versionIdMarker) {
        return listObjectVersionsInternal(s3TypeEnum, keyRelative, keyMarker, versionIdMarker, 1000)
                .flatMapSingle(response -> {
                    if (response.versions().size() > 0) {
                        return Single.just(response.versions().get(0).versionId());
                    } else {
                        if (response.isTruncated()) {
                            contextLogger.debug("getLatestVersion: listObjectVersionsResponse is truncated. "
                                    + "Looping back with keyMarker: " + response.nextKeyMarker()
                                    + ", versionIdMarker: " + response.nextVersionIdMarker());
                            return getLatestVersion(s3TypeEnum, keyRelative,
                                    response.nextKeyMarker(), response.nextVersionIdMarker());
                        } else {
                            return Single.error(keyRelativeNotFoundException(keyRelative));
                        }
                    }
                });
    }

    /**
     * Check if a versionId is a deleteMarker
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @return Boolean indicating if the versionId is a deleteMarker
     */
    protected Single<Boolean> isADeleteMarker(S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        if (StringUtils.isNotEmpty(versionId)) {
            return isADeleteMarker(s3TypeEnum, keyRelative, versionId, null, null);
        } else {
            return Single.just(false);
        }
    }

    protected Single<Boolean> isADeleteMarker(S3TypeEnum s3TypeEnum, String keyRelative, String versionId,
                                              String keyMarker, String versionIdMarker) {
        return listObjectVersionsInternal(s3TypeEnum, keyRelative, keyMarker, versionIdMarker, 1000)
                .flatMapSingle(response -> {
                    if (response.deleteMarkers().size() > 0) {
                        Optional<DeleteMarkerEntry> deleteMarker = response
                                .deleteMarkers()
                                .stream()
                                .filter(deleteMarkerEntry -> deleteMarkerEntry.versionId()
                                        .contains(versionId)).findFirst();
                        return Single.just(deleteMarker.isPresent());
                    } else {
                        if (response.isTruncated()) {
                            contextLogger.debug("isADeleteMarker: listObjectVersionsResponse is truncated. "
                                    + "Looping back with keyMarker: " + response.nextKeyMarker()
                                    + ", versionIdMarker: " + response.nextVersionIdMarker());
                            return isADeleteMarker(s3TypeEnum, keyRelative, versionId,
                                    response.nextKeyMarker(), response.nextVersionIdMarker());
                        } else {
                            return Single.just(false);
                        }
                    }
                });
    }

    /**
     * internal implementation of getTags
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @return GetObjectTaggingResponse Maybe representing object's tags
     */
    protected Maybe<GetObjectTaggingResponse> getTagsInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            String versionId) {
        GetObjectTaggingRequest.Builder builder = GetObjectTaggingRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative));

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        return ScheduledRxUtils.singleFromFuture(s3AsyncClient.getObjectTagging(builder.build()))
                .toMaybe();
    }

    protected Maybe<GetObjectTaggingResponse> getTagsInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getTagsInternal(s3TypeEnum, keyRelative, null);
    }

    /**
     * internal implementation to get object as bytes
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @return GetObjectResponse
     */
    protected Single<ResponseBytes<GetObjectResponse>> getObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                         String versionId) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey);

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    protected Single<ResponseBytes<GetObjectResponse>> getObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObjectInternal(s3TypeEnum, keyRelative, null);
    }

    /**
     * internal implementation to get object as bytes
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @param application targetApplication name
     * @return GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> getObjectInternalForTargetApplication(S3TypeEnum s3TypeEnum,
                                                                                             String keyRelative,
                                                                                             String versionId,
                                                                                             String application) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKeyForTargetApplication(s3TypeEnum, keyRelative, application);
        contextLogger.debug("FullKey: " + fullKey);
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(bucket)
                .key(fullKey);

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    /**
     * internal implementation of listObjects (should be used for internal calls)
     *
     * @param s3TypeEnum        s3TypeEnum
     * @param keyRelative       keyRelative
     * @param maxKeys           maxKeys
     * @param continuationToken continuationToken (null for listObjects)
     * @return {@code ListObjectsV2Response}
     */
    protected Single<ListObjectsV2Response> listObjectsInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int maxKeys,
            String continuationToken) {

        String pathIdentifier = "";
        if (continuationToken != null) {
            pathIdentifier = continuationToken.substring(continuationToken.length() - 8);
            continuationToken = continuationToken.substring(0, continuationToken.length() - 8);
        }

        // Check for old path identifier to fetch record directly from old path
        if (enableS3BackwardCompatibility && pathIdentifier.equals(OLD_PATH_ID)) {
            s3FileToBeCheckedOnOldPath.put(keyRelative, Boolean.TRUE);
        }

        ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .prefix(generateKey(s3TypeEnum, keyRelative))
                .delimiter(null)
                .maxKeys(maxKeys);

        // handling listNextBatchOfObjects case
        if (continuationToken != null && !TRANSITION_TO_OLD_PATH_TOKEN.equals(continuationToken)) {
            requestBuilder.continuationToken(continuationToken);
        }

        // response from s3
        CompletableFuture<ListObjectsV2Response> responseFromS3Future =
                s3AsyncClient.listObjectsV2(requestBuilder.build());
        Single<ListObjectsV2Response> responseFromS3 =
                ScheduledRxUtils.singleFromFuture(responseFromS3Future);

        AtomicReference<ListObjectsV2Response> finalResp = new AtomicReference<>();
        AtomicReference<String> s3ContinuationToken = new AtomicReference<>();
        AtomicReference<String> s3NextContinuationToken = new AtomicReference<>();
        String tempContinuationToken = continuationToken;
        return responseFromS3.flatMap(resp -> responseFromS3.map(ListObjectsV2Response::contents)
                .flattenAsObservable(items -> {
                    ArrayList<S3Object> keyList = new ArrayList<>(items);
                    finalResp.set(resp);
                    s3ContinuationToken.set(resp.continuationToken());
                    if (enableS3BackwardCompatibility
                            && !s3FileToBeCheckedOnOldPath.containsKey(keyRelative)
                            && resp.nextContinuationToken() == null) {
                        s3FileToBeCheckedOnOldPath.put(keyRelative, Boolean.TRUE);
                        // 1. if requested number of keys is more than number of returned keys from new path,
                        // fetch further keys from old path
                        if (items.size() < maxKeys) {
                            String finalContinuationToken = items.size() == 0 ? tempContinuationToken : null;
                            int noOfKeysToBeFetched = maxKeys - items.size();
                            contextLogger.debug("S3NewOldPath Record to be fetched from Old Path :  {}",
                                    noOfKeysToBeFetched);
                            listObjectsInternal(s3TypeEnum, keyRelative, noOfKeysToBeFetched, finalContinuationToken)
                                    .filter(latestResp -> latestResp.contents().size() > 0
                                            || StringUtils.isNotEmpty(latestResp.nextContinuationToken()))
                                    .map(latestResp -> {
                                        finalResp.set(latestResp);
                                        s3ContinuationToken.set(latestResp.continuationToken());
                                        s3NextContinuationToken.set(latestResp.nextContinuationToken());
                                        return latestResp.contents();
                                    })
                                    .map(objects -> keyList.addAll(objects))
                                    .blockingGet();
                        } else if (items.size() == maxKeys) {
                            // 2. if requested number of keys is equal to total number of keys exist on new path,
                            // return transition token for listNextBatchOfObjects
                            int noOfKeysToBeFetched = 1;
                            listObjectsInternal(s3TypeEnum, keyRelative, noOfKeysToBeFetched, null)
                                    .filter(latestResp -> latestResp.contents().size() == 1 || latestResp.isTruncated())
                                    .map(latestResp -> {
                                        s3NextContinuationToken.set(TRANSITION_TO_OLD_PATH_TOKEN
                                                + getPathIdentifier(keyRelative));
                                        return latestResp.contents();
                                    })
                                    .blockingGet();
                        }
                        s3FileToBeCheckedOnOldPath.remove(keyRelative); //To filter out the repeated keys
                    } else {
                        //To append the path identifier to next continuation token if it's not null
                        String nextContinuationToken = resp.nextContinuationToken() != null
                                    ? resp.nextContinuationToken() + getPathIdentifier(keyRelative)
                                : null;
                        s3NextContinuationToken.set(nextContinuationToken);
                    }
                    contextLogger.debug("S3NewOldPath Total records :  {}", keyList.size());
                    return keyList;
                })
                .flatMapSingle(s3Object -> hasAccessToS3Object(s3TypeEnum, s3Object)
                        .map(hasAccess -> Pair.of(s3Object, hasAccess)))
                .filter(Pair::getRight)
                .map(Pair::getLeft)
                .filter(s3Object -> !isAlreadyVisitedKey(keyRelative, s3Object.key()))
                .toSortedList(Comparator.comparing(S3Object::key))
                .map(filteredS3Objects -> {
                    contextLogger.debug("S3NewOldPath Total records After AC & Repeated Key Filter :  {}",
                            filteredS3Objects.size());
                    return ListObjectsV2Response.builder()
                            .commonPrefixes(finalResp.get().commonPrefixes())
                            .contents(filteredS3Objects)            // adding only filtered objects
                            .continuationToken(s3ContinuationToken.get())
                            .delimiter(finalResp.get().delimiter())
                            .encodingType(finalResp.get().encodingType())
                            .isTruncated(finalResp.get().isTruncated())
                            .keyCount(filteredS3Objects.size())     // adding only filtered objects size
                            .maxKeys(maxKeys)
                            .name(finalResp.get().name())
                            .nextContinuationToken(s3NextContinuationToken.get())
                            .prefix(finalResp.get().prefix())
                            .startAfter(finalResp.get().startAfter())
                            .build();
                }));

    }

    /**
     * To determine the path identifier
     *
     * @param keyRelative : Key Relative
     * @return String : path identifier
     */
    private String getPathIdentifier(String keyRelative) {
        if (enableS3BackwardCompatibility && s3FileToBeCheckedOnOldPath.containsKey(keyRelative)) {
            return OLD_PATH_ID;
        }
        return NEW_PATH_ID;
    }

    /**
     * To handle specific case when new path is sub-set of old path. It happens when keyRelative is blank.
     * S3 Objects fetching steps
     * 1. new path
     * 2. old path
     * Now, while executing the step 2, may encounter the new path and its sub folders again and those need to be
     * skipped.
     *
     * @param keyRelative : Key Relative
     * @param fullKey     : Full s3 path
     * @return Boolean : Repeated or not
     */
    private Boolean isAlreadyVisitedKey(String keyRelative, String fullKey) {
        if (enableS3BackwardCompatibility
                && s3FileToBeCheckedOnOldPath.containsKey(keyRelative)
                && StringUtils.isEmpty(keyRelative)
                && fullKey.substring(StringUtils.ordinalIndexOf(fullKey, "/", 3) + 1)
                .startsWith(PARTITION_BY_OWNER_ID + ownerId)) {
            return true;
        }
        return false;
    }

    /**
     * Internal method to list object versions
     *
     * @param s3TypeEnum      s3TypeEnum
     * @param keyRelative     keyRelative
     * @param keyMarker       keyMarker
     * @param versionIdMarker versionIdMarker
     * @param maxKeys         maxKeys
     * @return {@code Maybe<ListObjectVersionsResponse>}
     */
    protected Maybe<ListObjectVersionsResponse> listObjectVersionsInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            String keyMarker,
            String versionIdMarker,
            int maxKeys) {

        ListObjectVersionsRequest.Builder builder = ListObjectVersionsRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .prefix(generateKey(s3TypeEnum, keyRelative))
                .maxKeys(maxKeys);

        if (Objects.nonNull(keyMarker)) {
            builder.keyMarker(keyMarker);
        }

        if (Objects.nonNull(versionIdMarker)) {
            builder.versionIdMarker(versionIdMarker);
        }

        return ScheduledRxUtils.maybeFromFuture(s3AsyncClient.listObjectVersions(builder.build()))
                .map(response -> {
                    String fullKey = generateKey(s3TypeEnum, keyRelative);
                    ListObjectVersionsResponse.Builder responseBuilder = response.toBuilder();
                    // filter out rows only for the provided key relative
                    List<ObjectVersion> versions = response.versions().stream()
                            .filter(objectVersion -> {
                                contextLogger.info("objectVersion: {}, equals: {}",
                                        objectVersion.key(), objectVersion.key().equals(fullKey));
                                return objectVersion.key().equals(fullKey);
                            })
                            .collect(Collectors.toList());
                    //To trigger the fallback to old s3 path
                    if (enableS3BackwardCompatibility
                            && versions.isEmpty() && !s3FileToBeCheckedOnOldPath.containsKey(keyRelative)) {
                        throw new S3ClientInternalException("S3 Object Version is not found");
                    }
                    List<DeleteMarkerEntry> deleteMarkers = response.deleteMarkers().stream()
                            .filter(deleteMarker -> {
                                contextLogger.info("deleteMarker: {}, equals: {}",
                                        deleteMarker.key(), deleteMarker.key().equals(fullKey));
                                return deleteMarker.key().equals(fullKey);
                            })
                            .collect(Collectors.toList());
                    if (versions.size() < maxKeys) {
                        responseBuilder.isTruncated(false);
                    }
                    return responseBuilder.versions(versions).deleteMarkers(deleteMarkers).build();
                })
                .onErrorResumeNext(ex -> {
                    return fallbackWithExceptionHandling(ex, keyRelative,
                            () -> listObjectVersionsInternal(s3TypeEnum, keyRelative,  keyMarker, versionIdMarker,
                                    maxKeys),
                            () -> Maybe.error(ex),
                            Maybe.class);
                });
    }

    /**
     * Get schemaId from jsonObject
     *
     * @param jsonObject jsonObject
     * @return schemaId
     * @throws BadRequestException if schemaId is not found
     */
    protected String getSchemaIdFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        // check if null
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_ID)) {
            throw new BadRequestException("jsonObject or schemaId in jsonObject is null");
        }

        // check if schemaId and is blank
        String schemaId = jsonObject.getString(SCHEMA_ID);
        if (!StringUtils.isBlank(schemaId)) {
            return schemaId;
        } else {
            throw new BadRequestException("schemaId is blank");
        }
    }

    /**
     * Get schemaVersion in jsonObject
     *
     * @param jsonObject jsonObject
     * @return schemaVersion
     * @throws BadRequestException if schemaVersion is not found
     */
    protected int getSchemaVersionFromJsonObject(JsonObject jsonObject) throws BadRequestException {
        // check if null
        if (jsonObject == null || !jsonObject.containsKey(SCHEMA_VERSION)) {
            throw new BadRequestException("jsonObject or schemaVersion in jsonObject is null");
        }

        // check if schemaVersion and is blank
        Integer schemaVersion = MapUtils.getInteger(jsonObject.getMap(), SCHEMA_VERSION);
        if (schemaVersion == null) {
            throw new BadRequestException("schemaVersion is blank");
        }
        return schemaVersion;
    }

    /**
     * Check if user has access to read, update and delete
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return true if has access, else false
     */
    protected Single<Boolean> hasAccess(S3TypeEnum s3TypeEnum, String keyRelative) {
        // get the metadata
        return hasAccess(s3TypeEnum, keyRelative, false);
    }

    /**
     * Check if user has access to read, update and delete
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @param isUpdate    isUpdate
     * @return true if has access, else false
     */
    protected Single<Boolean> hasAccess(S3TypeEnum s3TypeEnum, String keyRelative, String versionId, boolean isUpdate) {
        // get the metadata
        return getObjectMetadata(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), versionId)
                .map(this::convertMetadataForAccessControl)
                .map(accessControlFields -> {
                    return wvAccessControls.hasAccess(keyRelative, accessControlFields, dnpHeaderData,
                            isUpdate, schemaValidator);
                });
    }

    protected Single<Boolean> hasAccess(S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        return hasAccess(s3TypeEnum, keyRelative, versionId, false);
    }

    protected Single<Boolean> hasAccess(S3TypeEnum s3TypeEnum, String keyRelative, boolean isUpdate) {
        return hasAccess(s3TypeEnum, keyRelative, null, isUpdate);
    }

    protected boolean hasAccess(String keyRelative, Map<String, String> metadata) throws Exception {
        return hasAccess(keyRelative, metadata, false);
    }

    protected boolean hasAccess(String keyRelative, Map<String, String> metadata, boolean isUpdate) throws Exception {
        metadata = removeSchemaPrefixFromMetadata(metadata);
        return wvAccessControls.hasAccess(keyRelative, convertMetadataForAccessControl(metadata),
                dnpHeaderData, isUpdate, schemaValidator);
    }

    /**
     * Convert metadata keys from snake_case to camelCase
     *
     * @param metadata metadata with keys in snake_case
     * @return metadata with keys in camelCase
     */
    protected Map<String, String> convertMetadataKeysToCamelCase(Map<String, String> metadata) {
        Map<String, String> result = new HashMap<>();
        metadata.keySet().forEach(key ->
                result.put(CaseUtils.snakeCaseToCamelCase(key), metadata.get(key)));
        return result;
    }

    /**
     * Convert metadata keys from snake_case to camelCase and convert schemaVersion from String
     * to Integer
     *
     * @param metadata metadata with keys in snake_case
     * @return metadata with keys in camelCase
     */
    protected Map<String, Object> convertMetadataForAccessControl(Map<String, String> metadata) {
        Map<String, Object> result = new HashMap<>();
        metadata.keySet().forEach(key -> {
            if (CaseUtils.snakeCaseToCamelCase(key).equals(SCHEMA_VERSION)) {
                var schemaVersion = Integer.valueOf(metadata.get(key));
                result.put(CaseUtils.snakeCaseToCamelCase(key), schemaVersion);
            } else {
                result.put(CaseUtils.snakeCaseToCamelCase(key), metadata.get(key));
            }
        });
        return result;
    }

    /**
     * Convert metadata keys from camelCase to snake_case
     *
     * @param metadata metadata with keys in camelCase
     * @return metadata with keys in snake_case
     */
    protected Map<String, String> convertMetadataKeysToSnakeCase(Map<String, String> metadata) {
        Map<String, String> result = new HashMap<>();
        metadata.keySet().forEach(key ->
                result.put(CaseUtils.camelCaseToSnakeCase(key), metadata.get(key)));
        return result;
    }

    /**
     * Construct jsonObject from metadata map and data json string
     * For metadata - filter out only those defined by schema (prefixed with "schema")
     * For data - convert the input jsonString to a JsonObject and add it to "data" element
     *
     * @param metadata    metadata
     * @param dataJsonStr data as json string
     * @return a json object
     */
    protected JsonObject constructJsonObjectInternal(Map<String, String> metadata, String dataJsonStr) {
        // construct the json object
        JsonObject jsonObject = new JsonObject();

        // add metadata
        metadata.keySet().forEach(key -> {
            // schema-defined attributes will have "schema" prefix, need to strip it off
            String valueAsString = metadata.get(key);
            key = key.startsWith(SCHEMA_PREFIX) ? key.substring(SCHEMA_PREFIX.length()) : key;
            switch (key) {
                case PARTNER_NETWORK_NODE_ID:
                case PROCESS_NETWORK_ID: {
                    // do not add PARTNER_NETWORK_NODE_ID and PROCESS_NETWORK_ID
                    // they are not part of standard metadata
                    break;
                }
                case SCHEMA_VERSION:
                case DATA_VERSION: {
                    // try converting to int
                    jsonObject.put(key, Try.of(() -> (Object) Integer.parseInt(valueAsString)).orElse(valueAsString));
                    break;
                }
                case CREATION_DATE_TIME:
                case LAST_UPDATED_DATE_TIME: {
                    // try converting to long
                    jsonObject.put(key, Try.of(() -> (Object) Long.parseLong(valueAsString)).orElse(valueAsString));
                    break;
                }
                default: {
                    jsonObject.put(key, valueAsString);
                    break;
                }
            }
        });
        var dataJson = JsonObject.fromJson(dataJsonStr)
                .orElseThrow(e -> {
                    contextLogger.error("PutModeledS3Object: failed to convert S3 object to json");
                    throw new InternalException("Failed to convert S3 data to json", e);
                });
        if (dataJson.containsKey(DATA_NODE) && dataJson.containsKey(SCHEMA_ID)) {
            jsonObject.put(JsonAttributes.DATA, dataJson.getJsonObject(DATA_NODE));
        } else {
            jsonObject.put(JsonAttributes.DATA, dataJson);
        }
        return jsonObject;
    }

    /**
     * Remove the "schema" prefix from the keys in the metadata
     *
     * @param metadataWithPrefix metadata with "schema" prefixed keys (usually when fetched straight from S3)
     * @return metadata without "schema" prefixed keys
     */
    protected Map<String, String> removeSchemaPrefixFromMetadata(Map<String, String> metadataWithPrefix) {
        // need to remove the prefix "schema" in schema-defined attributes
        Map<String, String> metadata = new HashMap<>();
        for (String key : metadataWithPrefix.keySet()) {
            // schema-defined attributes will have "schema" prefix, need to remove them
            if (key.startsWith(SCHEMA_PREFIX)) {
                String keyWithoutPrefix = key.substring(SCHEMA_PREFIX.length());
                metadata.put(keyWithoutPrefix, metadataWithPrefix.get(key));
            } else {
                metadata.put(key, metadataWithPrefix.get(key));
            }
        }
        return metadata;
    }

    protected Map<String, String> removeAccessControlsFieldsFromMetadata(Map<String, String> metadata) {
        // remove PARTNER_NETWORK_NODE_ID and PROCESS_NETWORK_ID fields from metadata
        // do not remove OWNER_ID as it is part of standard metadata fields
        if (metadata.containsKey(PARTNER_NETWORK_NODE_ID)) {
            metadata.remove(PARTNER_NETWORK_NODE_ID);
        }
        if (metadata.containsKey(PROCESS_NETWORK_ID)) {
            metadata.remove(PROCESS_NETWORK_ID);
        }
        return metadata;
    }

    protected void isValidSchemaIdAndVersionForUpdate(
            String schemaId,
            int schemaVersion,
            Map<String, String> metadata) throws BadRequestException {

        // check schemaId
        String schemaIdFromMetadata = metadata.get(SCHEMA_ID);
        if (isEmpty(schemaId) || isEmpty(schemaIdFromMetadata)) {
            throw new BadRequestException("Invalid schemaId=" + schemaId
                    + " : either the schemaId that was passed or fetched from metadata is empty");
        }
        if (!schemaId.equals(schemaIdFromMetadata)) {
            throw new BadRequestException("Invalid schemaId=" + schemaId
                    + " : must be same as the previous one");
        }

        // check schemaVersion
        if (isNull(schemaVersion) || isEmpty(metadata.get(SCHEMA_VERSION))) {
            throw new BadRequestException("Invalid schemaVersion=" + schemaId
                    + " : either the schemaVersion that was passed or fetched from metadata is empty");
        }
        int schemaVersionFromMetadata = Try.of(() -> Integer.parseInt(metadata.get(SCHEMA_VERSION)))
                .orElseThrow(throwable -> new BadRequestException("Invalid schemaVersion=" + schemaVersion
                        + " : failed to parse schemaVersion from metadata"));

        // schemaVersion cannot be lower than the previous version
        if (schemaVersion < schemaVersionFromMetadata) {
            throw new BadRequestException("Invalid schemaVersion=" + schemaVersion
                    + " : cannot update to a lower version of the schema");
        }
    }

    protected Map<String, String> extractMetadataFromJsonObject(JsonObject jsonObject) {
        Map<String, String> metadata = new HashMap<>();
        jsonObject.getMap().keySet().forEach(key -> {
            if (key.equals(JsonAttributes.DATA)) {
                // try to search for partnerNodeId in "data" element
                var dataNode = jsonObject.getJsonObject(JsonAttributes.DATA);
                if (dataNode != null) {
                    String partnerNodeId = dataNode.getString(PARTNER_NETWORK_NODE_ID);
                    // if found, add it to metadata
                    if (!(StringUtils.isEmpty(partnerNodeId)
                            && StringUtils.isBlank(partnerNodeId))) {
                        metadata.put(PARTNER_NETWORK_NODE_ID, partnerNodeId);
                    }
                }
            } else if (!INTERNALLY_POPULATED_METADATA_FIELDS.contains(key)) {
                // add to metadata if it is not supposed to be populated internally
                // prefix with "schema-" to differentiate from system-defined metadata
                metadata.put(SCHEMA_PREFIX + key, String.valueOf(jsonObject.getMap().get(key)));
            }
        });
        return metadata;
    }

    /**
     * is delta calculation is needed
     *
     * @return if true if delta calculation is needed, else return false
     */
    protected boolean isDeltaCalculationNeeded(TLCustomizationCache.Customization customization) throws Exception {
        if (Objects.nonNull(customization)) {
            JsonNode model = null;
            String modelAsString = customization.getModel();
            if (StringUtils.isEmpty(modelAsString)) {
                contextLogger.info("objectModel inside customization is empty, hence will skip fact generation");
            } else {
                model = ProcessChainUtils.convertToJsonNode(modelAsString);
            }
            return ProcessChainUtils.isDeltaCalculationNeeded(customization.getBusinessRuleValidatorManager(), model);
        }
        return false;
    }

    /**
     * Internal implementation to handle pipeline request to process -
     * - custom schema validation
     * - custom business rules validation
     * - generating fact message
     *
     * @param objectFromRequest objectFromRequest
     * @param objectFromStore   objectFromStore
     * @param action            action
     * @param customization     customization
     * @return PipelineRequestContextPack
     */
    protected Single<PipelineRequestContextPack> processPipelineRequest(
            String fullKey, JsonObject objectFromRequest, JsonObject objectFromStore, FactGenerator.Action action,
            TLCustomizationCache.Customization customization) throws Exception {

        // build the Pipeline Context
        PipelineRequestContextPack pack = new PipelineRequestContextPack();
        pack.setContextLogger(contextLogger);

        // get model from customization
        String modelInString = customization.getModel();
        JsonNode model = ProcessChainUtils.convertToJsonNode(modelInString);
        //create map with pathToAttribute:isDatameshfact value
        Map<String,Boolean> attributeMap = generateAttributeMap(model);
        contextLogger.debug("Attribute Map: {}", attributeMap);
        if (contextLogger.isDebugEnabled()) {
            contextLogger.debug("Attribute map for model {}", modelInString);
            attributeMap.forEach((key, val) -> contextLogger.debug("Key: {}, value: {}", key, val));
        }
        // populate the required fields
        String schemaId = null;
        Boolean isAudited = ProcessChainUtils.isAudited(model);
        contextLogger.debug("BaseS3Client object level isAudited flag value is : {}", isAudited);
        int schemaVersion = 0;

        JsonNode objectFromRequestJson = Objects.nonNull(objectFromRequest)
                ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromRequest)
                : ProcessChainUtils.createEmptyNode();

        JsonNode objectFromStoreJson = Objects.nonNull(objectFromStore)
                ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromStore)
                : ProcessChainUtils.createEmptyNode();

        JsonNode payloadFromRequestJson;
        JsonNode payloadFromStoreJson;

        if (action == FactGenerator.Action.DELETE) {
            if (objectFromStore == null) {
                String message = "ProcessPipelineRequest: Object from store is null for action: " + action.toString();
                contextLogger.error(message);
                throw new BadRequestException(message);
            }
            schemaId = getSchemaIdFromJsonObject(objectFromStore);
            schemaVersion = getSchemaVersionFromJsonObject(objectFromStore);
            payloadFromRequestJson = ProcessChainUtils.createEmptyNode();
            payloadFromStoreJson = objectFromStoreJson.get(DATA_NODE);
        } else {
            if (action == FactGenerator.Action.UPDATE && objectFromStore == null) {
                String message = "ProcessPipelineRequest: Object from store is null for action: " + action.toString();
                contextLogger.error(message);
                throw new BadRequestException(message);
            }
            if (objectFromRequest == null) {
                String message = "ProcessPipelineRequest: Object from request is null for action: " + action.toString();
                contextLogger.error(message);
                throw new BadRequestException(message);
            }
            schemaId = getSchemaIdFromJsonObject(objectFromRequest);
            schemaVersion = getSchemaVersionFromJsonObject(objectFromRequest);
            payloadFromRequestJson = objectFromRequestJson.get(DATA_NODE);
            payloadFromStoreJson = objectFromStoreJson.has(DATA_NODE)
                    ? objectFromStoreJson.get(DATA_NODE)
                    : ProcessChainUtils.createEmptyNode();
        }

        //Checking isLargePayload
        Boolean isLargeObject;
        int payloadSize = objectFromRequestJson.toString().getBytes(StandardCharsets.UTF_8).length;
        contextLogger.debug("objectFromRequestJson:{}, payloadSize:{}", objectFromRequestJson, payloadSize);
        if (payloadSize >= 512000) {
            isLargeObject = true;
        } else {
            isLargeObject = false;
        }

        // get business rule validator from customization
        BusinessRuleValidatorManager businessRuleValidatorManager = customization.getBusinessRuleValidatorManager();
        String reasonForChange = "";
        String onBehalfOfApplication = StringUtils.isNotEmpty(contextualOwner) && !contextualOwner.equals(ownerId)
                ? application
                : "";
        PipelineRequestContext context = PipelineRequestContext.builder()
                .setDataModel(model)
                .setBusinessRuleValidatorManager(businessRuleValidatorManager)
                .setObjectId(fullKey)
                .setObjectSchemaName(schemaId)
                .setObjectSchemaVersion(schemaVersion)
                .setOnBehalfOfApplication(onBehalfOfApplication)
                .setObjectFromRequest(objectFromRequestJson)
                .setObjectFromStore(objectFromStoreJson)
                .setPayloadFromRequest(payloadFromRequestJson)
                .setPayloadFromStore(payloadFromStoreJson)
                .setAction(action)
                .setReasonForChange(reasonForChange)
                .setAttributeMap(attributeMap)
                .setIsAudited(isAudited)
                .setIsLargeObject(isLargeObject)
                .build();
        pack.setPipelineRequestContextList(Arrays.asList(context));

        contextLogger.debug("context: source: {}", context.getPayloadFromStore());
        contextLogger.debug("context: dest: {} ", context.getObjectFromRequest());

        WriteRequestProcessorChain writeRequestProcessorChain = new WriteRequestProcessorChain(contextLogger);
        Single<PipelineRequestContextPack> contextPackSingle = writeRequestProcessorChain.handle(pack)
                .doOnSuccess(contextPack -> {
                    contextLogger.info("ProcessPipelineRequest: Successfully processed pipeline request");
                })
                .doOnError(e -> {
                    contextLogger.error("ProcessPipelineRequest: Failed to process pipeline request", e);
                });

        return wrapInMetricsSingle(contextPackSingle, S3MetricsEnum.HANDLE_PROCESSOR_CHAIN);
    }

    /**
     * Generates Attribute map of the model of only top-level
     * @param model json model with attribute details
     * @return map of attribute path to data-mesh value
     */
    private Map<String, Boolean> generateAttributeMap(JsonNode model) {
        Map<String, Boolean> map = new HashMap<>();
        contextLogger.debug("generateAttributeMap::model" + model);
        if (null != model) {
            JsonNode dataNode = model.get(JsonAttributes.DATA);
            ArrayNode attributes = (ArrayNode) dataNode.get(JsonAttributes.OBJECT_TYPE_CONTAINS_ATTRIBUTES);
            for (JsonNode attribute : attributes) {
                if (attribute.get(JsonAttributes.DATA_MESH) != null) {
                    boolean isDatameshFact = attribute.get(JsonAttributes.DATA_MESH)
                            .get(JsonAttributes.IS_DATA_MESH_FACT).booleanValue();
                    String path = attribute.get(JsonAttributes.OBJECT_TYPE).asText();
                    contextLogger.info("Adding key to attribute map:" + path);
                    map.put(path, isDatameshFact);
                }
            }
            ArrayNode nestedAttributes = (ArrayNode) dataNode.get(JsonAttributes.OBJECT_TYPE_CONTAINS_OBJECT_TYPE);
            for (JsonNode attribute : nestedAttributes) {
                String parent = attribute.get(JsonAttributes.OBJECT_TYPE).asText();
                contextLogger.debug("Attribute: generateAttributeMap: " + attribute);
                boolean parentDataMeshFlag;
                if (attribute.has(JsonAttributes.IS_DATA_MESH_FACT)) {
                    parentDataMeshFlag = attribute.get(JsonAttributes.IS_DATA_MESH_FACT).booleanValue();
                } else {
                    parentDataMeshFlag = true;
                }
                if (attribute != null) {
                    ArrayNode nesAttributes = (ArrayNode) attribute.get(JsonAttributes.ATTRIBUTES);
                    if (nesAttributes != null) {
                        for (JsonNode nesAttribute : nesAttributes) {
                            if (nesAttribute != null) {
                                map = generateAttributeMapForNestedFields(nesAttribute,
                                        parent, map, parentDataMeshFlag);
                            }
                        }
                    }
                }
            }
        }
        return map;
    }

    /**
     * Generates Attribute map of the model for nested fields
     * @param attribute attribute
     * @param parent parent
     * @param map map
     * @param parentDataMeshFlag parentDataMeshFlag
     * @return map
     */
    public Map<String, Boolean> generateAttributeMapForNestedFields(JsonNode attribute,
                                                                    String parent,
                                                                    Map<String, Boolean> map,
                                                                    boolean parentDataMeshFlag) {
        if (attribute.has(JsonAttributes.TYPE_DEF)) {
            JsonNode typedefNode =  attribute.get(JsonAttributes.TYPE_DEF);
            ArrayNode nesAttribute = (ArrayNode) typedefNode.get(JsonAttributes.ATTRIBUTES);
            parent = parent + "/" + attribute.get(JsonAttributes.NAME).asText();
            for (JsonNode nesNesAttribute : nesAttribute) {
                boolean nestedParentDataMeshFlag = attribute.get(JsonAttributes.IS_DATA_MESH_FACT).booleanValue();
                generateAttributeMapForNestedFields(nesNesAttribute, parent, map, nestedParentDataMeshFlag);
            }
        } else {
            boolean isDatameshFact = attribute.get(JsonAttributes.IS_DATA_MESH_FACT).booleanValue();
            String path = parent + "/" + attribute.get(JsonAttributes.NAME).asText();
            contextLogger.debug("Adding key to attribute map:" + path);
            if (!parentDataMeshFlag) {
                map.put(path, false);
                map.put(parent, false);
            } else if (parentDataMeshFlag) {
                map.put(path, isDatameshFact);
            } else {
                map.put(path, isDatameshFact);
            }
        }

        return map;
    }

    /**
     * Validate JsonObject
     *
     * @param jsonObject jsonObject
     * @return true if valid
     */
    protected Try<Boolean> validateJsonObject(JsonObject jsonObject) throws Exception {
        String schemaId = getSchemaIdFromJsonObject(jsonObject);
        int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
        Schema schema = schemaValidator.getSchema(schemaId, schemaVersion);
        if (schema == null) {
            throw schemaNotFoundException(schemaId, schemaVersion);
        }
        return schemaValidator.validateData(schema, JsonUtils.fromString(jsonObject.toString()))
                .map(() -> true);
    }

    /*
        Exceptions
    */
    protected BadRequestException emptyKeyRelativeException() {
        return new BadRequestException("keyRelative cannot be empty");
    }

    protected NotFoundException keyRelativeNotFoundException(String keyRelative) {
        return new NotFoundException(String.format("keyRelative %s not found", keyRelative));
    }

    protected NotFoundException versionIdNotFoundException(String keyRelative, String versionId) {
        return new NotFoundException(String.format("versionId: %s not found for keyRelative: %s",
                versionId, keyRelative));
    }

    protected BadRequestException keyAlreadyExistsException(String keyRelative) {
        return new BadRequestException(String.format("keyRelative %s already exists", keyRelative));
    }

    protected NotFoundException schemaNotFoundException(String schemaId, int schemaVersion) {
        return new NotFoundException(String.format("Schema not found, schemaId:%s, schemaVersion:%d",
                schemaId, schemaVersion));
    }

    protected AccessDeniedException accessDeniedException() {
        return new AccessDeniedException("Access Denied");
    }

    protected AccessDeniedException accessDeniedException(String message) {
        return new AccessDeniedException(message);
    }

    protected InternalServerErrorException cacheLockException(String cacheKey, Throwable ex) {
        return new InternalServerErrorException("Failed to acquire a lock cacheKey: " + cacheKey, ex);
    }

    protected InternalServerErrorException cacheInvalidationException(String cacheKey, Throwable ex) {
        return new InternalServerErrorException("Failed to invalidate cacheKey: " + cacheKey, ex);
    }

    protected InternalServerErrorException cacheInvalidationException(List<String> cacheKeys, Throwable ex) {
        return new InternalServerErrorException("Failed to invalidate one or more cacheKeys: " + cacheKeys, ex);
    }

    protected InternalServerErrorException failedToSendFactMessageException(String message, Throwable ex) {
        return new InternalServerErrorException(message, ex);
    }

    private Single<Boolean> hasAccessToS3Object(S3TypeEnum s3TypeEnum, S3Object s3Object) {
        return getObjectMetadata(getBucketByType(s3TypeEnum), s3Object.key())
                .map(this::convertMetadataForAccessControl)
                .map(accessControlFields -> {
                    // if user does not have access, return false
                    if (!wvAccessControls.hasAccess(s3Object.key(), accessControlFields,
                            dnpHeaderData, false, schemaValidator)) {
                        return false;
                    } else {
                        return true;
                    }
                });
    }

    protected boolean isFactGenerationDisabled() {
        return wvFactGenerationConfig == null ? false : wvFactGenerationConfig.isFactGenerationDisabled();
    }

    protected boolean skipFailingTxInCaseOfErrorsWhileFactGeneration() {
        return wvFactGenerationConfig == null ? false : wvFactGenerationConfig.skipFailingTxInCaseOfErrors();
    }

    protected String getUserId() {

        return tokenClient.getUserId();
    }

    /**
     * Publish fact message using MessageClientRx
     *
     * @param factMessage factMessage
     * @return Completable
     * @throws WvClientException in case of MessageClientRx is not initialized
     */
    public Completable publishFactMessageRx(DatameshPipelineManagerDataMeshFactV3 factMessage)
            throws WvClientException {
        if (messageClientRx == null) {
            String message = "Unable to publish fact message: MessageClientRx passed to S3ClientRx instance is null";
            contextLogger.info(message);
            throw new WvClientException(message);
        }
        contextLogger.info("Publishing factMessage:{}", factMessage);
        String factId = factMessage.getId();
        var messageType = ProcessChainUtils.getDatameshFactMessageType(messageClientRx);
        Completable publishFactCompletable = this.messageClientRx.publishFact(messageType, factMessage)
                .doOnComplete(() -> {
                    contextLogger.info("DATA_MESH_PUBLISH: BaseS3Client: Successfully published fact message, "
                            + "factId: " + factId + " and messageType:" + messageType);
                })
                .doOnError(e -> {
                    contextLogger.error("DATA_MESH_PUBLISH: BaseS3Client: Failed to publish fact message, "
                            + "factId: " + factId, e);
                });

        return wrapInMetricsCompletable(publishFactCompletable, S3MetricsEnum.PUBLISH_FACT_MESSAGE);
    }

    /**
     * Internal method to handle S3 exceptions
     *
     * @param ex exception
     * @return Maybe
     */
    protected Maybe handleExceptionMaybe(Throwable ex, S3TypeEnum s3Type, String keyRelative) {
        if (ex instanceof NoSuchKeyException
                || (ex.getMessage() != null && ex.getMessage().contains("NoSuchKeyException"))) {
            contextLogger.warn("Trying to access s3Type: {}, keyRelative: {} : NoSuchKeyException."
                    + "Returning Maybe.empty()", s3Type, keyRelative, ex);
            return Maybe.empty();
        }
        if (ex.getMessage() != null && (ex.getMessage().contains("The specified version does not exist")
                || ex.getMessage().contains("Invalid version id specified"))) {
            contextLogger.debug("Trying to access s3Type: {}, keyRelative: {} : InvalidVersionId."
                    + "Returning Maybe.empty()", s3Type, keyRelative, ex);
            return Maybe.empty();
        }
        contextLogger.debug("Trying to access s3Type: {}, keyRelative: {} : {}. ",
                s3Type, keyRelative, ex.getClass().getSimpleName(), ex);
        return Maybe.error(ex);
    }

    /**
     * To retry on old path in case of request fails to retrieve a s3 file from new path (ownerId based)
     *
     * @param ex : Execption to be checked if reported one is NoSuchKeyException or not
     * @param keyRelative : key relative acts as primary key
     * @param fallbackExec : Function to be executed as fallback mechanism
     * @param errorExec : Function to be executed to handle the error
     * @param resType : Response type of fallbackExec & errorExec
     * @param <T> : Generic type based on resType
     * @return T
     */
    protected <T> T fallbackWithExceptionHandling(Throwable ex, String keyRelative, Supplier<T> fallbackExec,
                                                  Supplier<T> errorExec, Class<T> resType) {
        Boolean isS3FileToBeCheckedOnOldPath = (ex instanceof NoSuchKeyException
                || ex.getCause() instanceof NoSuchKeyException
                || ex instanceof S3ClientInternalException
                || ex.getMessage().contains("The specified version does not exist"))
                && !s3FileToBeCheckedOnOldPath.containsKey(keyRelative) ? Boolean.TRUE : Boolean.FALSE;
        if (enableS3BackwardCompatibility && isS3FileToBeCheckedOnOldPath) {
            s3FileToBeCheckedOnOldPath.put(keyRelative, Boolean.TRUE);
            return resType.cast(fallbackExec.get());
        }
        return resType.cast(errorExec.get());
    }

    /**
     * Internal method to handle S3 exceptions
     *
     * @param ex exception
     * @return Single
     */
    protected Single handleExceptionSingle(Throwable ex, S3TypeEnum s3Type, String keyRelative, String versionId) {
        if (ex instanceof NoSuchKeyException
                || (ex.getMessage() != null && ex.getMessage().contains("NoSuchKeyException"))) {
            contextLogger.debug("Trying to access s3Type: {}, keyRelative: {} : NoSuchKeyException."
                    + "Returning Maybe.empty()", s3Type, keyRelative, ex);
            return Single.error(keyRelativeNotFoundException(keyRelative));
        }
        if (ex.getMessage() != null && (ex.getMessage().contains("The specified version does not exist")
                || ex.getMessage().contains("Invalid version id specified"))) {
            contextLogger.debug("Trying to access s3Type: {}, keyRelative: {} : InvalidVersionId."
                    + "Returning Maybe.empty()", s3Type, keyRelative, ex);
            return Single.error(versionIdNotFoundException(keyRelative, versionId));
        }
        contextLogger.debug("Trying to access s3Type: {}, keyRelative: {} : {}. ",
                s3Type, keyRelative, ex.getClass().getSimpleName(), ex);
        return Single.error(ex);
    }

    /**
     * This function transforms metadata for aws s3
     *
     * @param metadata                       metadata that needs to be transforned
     * @param processNetworkIdExistsInSchema bool value if processNetworkI in schema
     * @param jsonObject                     orgininal jsonObject from
     * @param objectFromStore                jsonObject from aws3
     * @param update                         bool value whether it was an update
     * @param keyRelative                    relative key of aws s3 bucket
     * @return transformed metadata
     * @throws Exception if access to aws s3 object is denied
     */
    protected Map<String, String> transformMetadata(Map<String, String> metadata,
                                                    AtomicBoolean processNetworkIdExistsInSchema,
                                                    JsonObject jsonObject,
                                                    JsonObject objectFromStore, boolean update,
                                                    String keyRelative)
            throws Exception {

        contextLogger
                .debug("PutS3ModeldObject: transformMetadata metadata: {}, "
                                + "processNetworkIdExistsInSchema: {}, "
                                + "jsonObject: {}, objectFromStore: {}, "
                                + "update: {}, keyRelative: {}",
                        metadata, processNetworkIdExistsInSchema, jsonObject, objectFromStore,
                        update, keyRelative);
        // put ownerId
        putIntoMetadataAndJsonObject(metadata, jsonObject, Pair.of(OWNER_ID, ownerId));
        // put contextualOwnerId
        if (StringUtils.isNotEmpty(contextualOwner)) {
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(CONTEXTUAL_OWNER_ID, contextualOwner));
        }
        // put processNetworkId in metadata and also overwrite it in jsonObject
        if (processNetworkIdExistsInSchema.get() && processNetworkId != null) {
            metadata.put(PROCESS_NETWORK_ID, processNetworkId);
            JsonObject dataNodeWithProcessNetworkId = jsonObject
                    .getJsonObject(JsonAttributes.DATA);
            dataNodeWithProcessNetworkId.put(PROCESS_NETWORK_ID, processNetworkId);
            jsonObject.put(JsonAttributes.DATA, dataNodeWithProcessNetworkId);
        }

        // put createdByUserId, lastUpdatedByUserId, creationDateTime and lastUpdatedDateTime
        if (update) {
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(CREATED_BY_USER_ID, objectFromStore
                            .getString(CREATED_BY_USER_ID, "")),
                    Pair.of(LAST_UPDATED_BY_USER_ID, objectFromStore
                            .getString(CREATED_BY_USER_ID, "")));
            if (objectFromStore.containsKey(CREATION_DATE_TIME)) {
                putIntoMetadataAndJsonObject(metadata, jsonObject, Pair.of(CREATION_DATE_TIME,
                        objectFromStore.getLong(CREATION_DATE_TIME).toString()));
            }
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(LAST_UPDATED_DATE_TIME, String.valueOf(DnpUtils.utcNow())));
        } else {
            putIntoMetadataAndJsonObject(metadata, jsonObject,
                    Pair.of(CREATED_BY_USER_ID, getUserId()),
                    Pair.of(CREATION_DATE_TIME, String.valueOf(DnpUtils.utcNow())));
        }

        if (!hasAccess(keyRelative, metadata, update)) {
            throw accessDeniedException();
        }
        return convertMetadataKeysToSnakeCase(metadata);
    }

    /**
     * Put into same key and value into jsonObject and Metadata.
     *
     * @param metaData   metadata of jsonObject
     * @param jsonObject jsonObject to be inserted in aws s3
     * @param pairs      Pairs of key and value
     */
    private void putIntoMetadataAndJsonObject(Map<String, String> metaData, JsonObject jsonObject,
                                              Pair<String, String>... pairs) {
        for (Pair<String, String> pair : pairs) {
            metaData.put(pair.getLeft(), pair.getRight());
            jsonObject.put(pair.getLeft(), pair.getRight());
        }
    }
}
