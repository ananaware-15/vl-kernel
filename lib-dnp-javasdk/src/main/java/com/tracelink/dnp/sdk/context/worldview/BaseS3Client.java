package com.tracelink.dnp.sdk.context.worldview;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.adminutils.workflow.WorkflowData;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESApiVersionEnum;
import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToGetRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedToPutRequest;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedUrlParams;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.OptimisticLockingException;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.conditionv1.Data;
import com.tracelink.dnp.pojos.common.conditionv1.WorkflowState;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv6.DatameshPipelineManagerDataMeshFactV6;
import com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.OpensearchManagerDocumentObjectTypeDefinitionV1;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.S3ClientOwner;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.tika.TikaProcessor;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.ProcessChainUtils;
import com.tracelink.dnp.sdk.context.worldview.utils.S3MultiPartUploadWithJsonParser;
import com.tracelink.dnp.sdk.context.worldview.utils.S3ObjectMetadataInternal;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.context.worldview.utils.SimpleS3MultiPartUpload;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.context.worldview.utils.WvFactGenerationConfig;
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
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.client.exception.WvClientException;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.common.schema.Schema;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.common.util.schema.ROTProperties;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.common.util.schema.RftVersionedFileAttachment;
import com.tracelink.wv.utils.factgen.FactGenerator;
import com.tracelink.wv.utils.pipeline.cache.TLROTSchemaInfoCache;
import com.tracelink.wv.utils.pipeline.cache.TLCustomizationCache;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContext;
import com.tracelink.wv.utils.pipeline.context.PipelineRequestContextPack;
import com.tracelink.wv.utils.pipeline.processor.chain.WriteRequestProcessorChain;
import com.tracelink.wv.utils.pipeline.rule.RuleValidatorManager;
import com.tracelink.wv.utils.common.util.schema.SchemaUtils;
import com.tracelink.wv.utils.util.Guid;
import com.tracelink.wv.utils.util.schema.SubTypeUtils;
import com.tracelink.wvcache.CacheException;
import com.tracelink.wvcache.LockAcquisitionException;
import com.tracelink.wvcache.rx.datacache.LoadedData;
import com.tracelink.wvcache.rx.impl.MemCacheKey;
import com.tracelink.wvcache.utils.CacheExceptionUtils;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.opensearch.action.DocWriteRequest;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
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
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectVersion;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingRequest;
import software.amazon.awssdk.services.s3.model.PutObjectTaggingResponse;
import software.amazon.awssdk.services.s3.model.S3Object;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.Tag;
import software.amazon.awssdk.services.s3.model.Tagging;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedPutObjectRequest;
import software.amazon.awssdk.services.s3.presigner.model.PutObjectPresignRequest;

import java.io.InputStream;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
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
import java.util.Collections;
import java.util.Date;
import java.util.NoSuchElementException;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapter;

import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.BEGIN_STATE;
import static com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper.ROUTE_OWNER_ID;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.collectFileAttachmentFields;
import static com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils.rollBackTags;
import static com.tracelink.dnp.sdk.context.worldview.utils.S3Utils.filterPartnerNetworkFieldsFromMetadata;
import static com.tracelink.dnp.sdk.context.worldview.utils.S3Utils.getErrorCode;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MPF_SYSTEM_NAME;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.isNull;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.worldview.rx.WorkflowS3Adapter;
import com.tracelink.dnp.sdk.context.worldview.rx.ElasticsearchClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ObjectLoader;
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.context.worldview.utils.Gen2WVFileOperationsUtils;
import com.tracelink.dnp.api.exceptions.DnpException;

/**
 * Class to hold common functionalities between rx and non-rx client
 */
public abstract class BaseS3Client extends BaseWorldviewClient {

    private static final ObjectMapper OBJECT_MAPPER = Json.IMPL.getMapper();
    public static final String PARTITION_BY_OWNER_ID = "ownerid=";
    //We release the optimistic locking lock with this below delay to make sure that the
    //next transaction get a non-stale read of the metadata.
    public static final int OPTIMISTIC_LOCK_INVALIDATION_DELAY_MS = 500;
    public static final int OPTIMISTIC_LOCKING_EXPIRY_TIMEOUT = 60;
    //This prefix is to add a differentiation to the cache key for
    //s3 optimistic locking, than the one introduced in TLNK-34163
    public static final String OPTIMISTIC_LOCK_PREFIX = "S3_OPTIMISTIC_LOCK-";
    public static final String OWNER_ID_IN_PRESIGNEDURL = "ownerid%3D";
    public static final String TRANSITION_TO_OLD_PATH_TOKEN = "NTNv7j0TuYARvmNMmWXo6fKvM4o6nv/aUi9ryX38ZH+L1bkrnD1"
            + "ObOQ8JAUmHCBq7Iy7otZcyAagBLHVKvvYaIpmMuxmARQ97jUVG16Jkpkp1wXOPsrF9zwew6TpczyHkHgX5EuLg2Mew";
    public static final String OLD_PATH_ID = "6g8xa907";
    public static final String NEW_PATH_ID = "eot4csj3";
    public static final String OBJECT_ID_KEYWORD = "objectId";
    protected Map<String, S3BucketConfiguration> bucketMap;
    protected Map<Class<? extends IS3Category>, List<String>> s3TypeToBucketMap;
    protected String defaultBucketName;
    public static final String LATEST_VERSION_GUID = "00000000-0000-0000-0000-000000000000";
    public static final String VERSION_DELIMITER = "#";
    public static final int SIZE_5_MB = 1024 * 1024 * 5;
    protected final S3Presigner presigner;
    protected final S3Configuration s3Configuration;
    protected final S3Client s3Client;
    protected final S3AsyncClient s3AsyncClient;
    protected final Vertx vertx;
    protected final ModuleContext moduleContext;
    protected final MessageClient messageClient;
    protected final MessageClientRx messageClientRx;
    protected final EventClientRx eventClientRx;
    protected final WriteRequestProcessorChain writeRequestProcessorChain;

    protected boolean isLinkingOn;
    protected Set<String> linkingOffObjectTypes;
    boolean isAccessControlsDisabled;
    protected WvFactGenerationConfig wvFactGenerationConfig;
    protected TLAuthzTokenClient tokenClient;
    protected RedisClient redisClient;
    protected Boolean enableS3BackwardCompatibility;
    protected S3ClientRxCacheAdapter cacheAdapter;
    protected S3ClientOwner s3ClientOwner;
    protected DnpContextRx dnpContextRx;
    private static volatile HttpClient httpClient;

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
    public static final String SCHEMA_PREFIX = "schema-";
    protected static final String HTTP_HEADER_CONTENT_TYPE = "Content-Type";
    protected static final String HTTP_HEADER_CONTENT_DISPOSITION = "Content-Disposition";
    // Set of blacklisted MIME types (executable files and others you want to block)
    public static final Set<String> BLACKLISTED_FILE_TYPES = Set.of(
            "application/x-msdownload", "application/x-msdos-program", "application/octet-stream",
            "application/x-msi", "application/x-windows-installer",
            "application/x-ms-installer", "application/x-ole-storage", "application/x-sh",
            "application/x-shar", "text/x-shellscript", "application/bat",
            "application/x-bat", "application/textedit", "zz-application/zz-winassoc-ini",
            "application/x-shellscript", "application/vnd.microsoft.portable-executable",
            "text/x-ini","text/x-sh"
    );
    public static final Set<String> BLACKLISTED_EXTENSIONS = Set.of("sh", "bat", "exe",
            "msi", "ini", "bash", "dll");


    protected BaseS3Client(Vertx vertx,
                           DnpHeaderData dnpHeaderData,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig,
                           ContextLogger contextLogger,
                           ClientSchemaManager clientSchemaManager,
                           WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient,
                           MessageClientRx messageClientRx,
                           RedisClient redisClient,
                           SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig,
                           WvAccessControls wvAccessControls,
                           ModuleContext moduleContext) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, messageClient, messageClientRx, redisClient, solutionClient,
                wvFactGenerationConfig, wvAccessControls, moduleContext, null);
    }

    protected BaseS3Client(Vertx vertx,
                           DnpHeaderData dnpHeaderData,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig,
                           ContextLogger contextLogger,
                           ClientSchemaManager clientSchemaManager,
                           WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient,
                           MessageClientRx messageClientRx,
                           RedisClient redisClient,
                           SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig,
                           WvAccessControls wvAccessControls,
                           ModuleContext moduleContext,
                           EventClientRx eventClientRx) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient, eventClientRx);
        this.vertx = vertx;
        this.s3Configuration = clientConfig.getS3Configuration();
        this.s3Client = s3Client;
        this.s3AsyncClient = s3AsyncClient;
        this.messageClient = messageClient;
        this.messageClientRx = messageClientRx;
        this.eventClientRx = eventClientRx;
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
                           ClientSchemaManager clientSchemaManager, WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient, RedisClient redisClient, SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig, WvAccessControls wvAccessControls,
                           ModuleContext moduleContext) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, messageClient, null, redisClient, solutionClient,
                wvFactGenerationConfig,
                wvAccessControls, moduleContext);
    }

    protected BaseS3Client(Vertx vertx, DnpHeaderData dnpHeaderData, S3Client s3Client, S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig, ContextLogger contextLogger,
                           ClientSchemaManager clientSchemaManager, WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClientRx messageClientRx, RedisClient redisClient, SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig, WvAccessControls wvAccessControls,
                           ModuleContext moduleContext, EventClientRx eventClientRx) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, null, messageClientRx, redisClient, solutionClient,
                wvFactGenerationConfig,
                wvAccessControls, moduleContext, eventClientRx);
    }

    protected BaseS3Client(Vertx vertx,
                           DnpHeaderData dnpHeaderData,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig,
                           ContextLogger contextLogger,
                           ClientSchemaManager clientSchemaManager,
                           WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient,
                           MessageClientRx messageClientRx,
                           RedisClient redisClient,
                           SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig,
                           WvAccessControls wvAccessControls,
                           ModuleContext moduleContext,
                           S3ClientRxCacheAdapter cacheAdapter,
                           S3ClientOwner s3ClientOwner,
                           DnpContextRx dnpContextRx) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, messageClient, messageClientRx, redisClient, solutionClient,
                wvFactGenerationConfig, wvAccessControls, moduleContext, null, cacheAdapter,
                s3ClientOwner, dnpContextRx);
    }

    protected BaseS3Client(Vertx vertx,
                           DnpHeaderData dnpHeaderData,
                           S3Client s3Client,
                           S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig,
                           ContextLogger contextLogger,
                           ClientSchemaManager clientSchemaManager,
                           WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClient messageClient,
                           MessageClientRx messageClientRx,
                           RedisClient redisClient,
                           SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig,
                           WvAccessControls wvAccessControls,
                           ModuleContext moduleContext,
                           EventClientRx eventClientRx,
                           S3ClientRxCacheAdapter cacheAdapter,
                           S3ClientOwner s3ClientOwner,
                           DnpContextRx dnpContextRx) {
        super(contextLogger, dnpHeaderData, clientSchemaManager, wvAccessControls,
                worldviewMetricRegistry, redisClient, solutionClient, eventClientRx);
        this.vertx = vertx;
        this.s3Configuration = clientConfig.getS3Configuration();
        this.s3Client = s3Client;
        this.s3AsyncClient = s3AsyncClient;
        this.messageClient = messageClient;
        this.messageClientRx = messageClientRx;
        this.eventClientRx = eventClientRx;
        this.redisClient = redisClient;
        this.moduleContext = moduleContext;

        this.isLinkingOn = wvAccessControls.isLinkingOn();
        this.linkingOffObjectTypes = wvAccessControls.getLinkingOffObjectTypes();
        this.isAccessControlsDisabled = wvAccessControls.isAccessControlsDisabled();
        this.wvFactGenerationConfig = wvFactGenerationConfig;
        this.tokenClient = wvAccessControls.getTokenClient();
        this.dnpContextRx = dnpContextRx;

        this.writeRequestProcessorChain = new WriteRequestProcessorChain(contextLogger);

        this.presigner = S3Presigner.builder()
                .credentialsProvider(clientConfig.getCredentialsProvider())
                .region(clientConfig.getRegion())
                .build();
        this.cacheAdapter = cacheAdapter;
        this.s3ClientOwner = s3ClientOwner;

        Try.run(this::initialize)
                .onFailure(e -> contextLogger.error("Failed to initialize s3 instance", e))
                .orElseThrow(e -> new RuntimeException("Failed to initialize S3", e));
        enableS3BackwardCompatibility = MapUtils
                .getBoolean(moduleContext.getConfigMap(), "enableS3BackwardCompatibility", true);
        contextLogger.debug("EnableS3BackwardCompatibility: " + enableS3BackwardCompatibility);
    }

    protected BaseS3Client(Vertx vertx, DnpHeaderData dnpHeaderData, S3Client s3Client, S3AsyncClient s3AsyncClient,
                           AwsClientConfiguration clientConfig, ContextLogger contextLogger,
                           ClientSchemaManager clientSchemaManager, WorldviewMetricRegistry worldviewMetricRegistry,
                           MessageClientRx messageClientRx, RedisClient redisClient, SolutionClient solutionClient,
                           WvFactGenerationConfig wvFactGenerationConfig, WvAccessControls wvAccessControls,
                           ModuleContext moduleContext, EventClientRx eventClientRx,
                           S3ClientRxCacheAdapter cacheAdapter, S3ClientOwner s3ClientOwner,
                           DnpContextRx dnpContextRx) {
        this(vertx, dnpHeaderData, s3Client, s3AsyncClient, clientConfig, contextLogger, clientSchemaManager,
                worldviewMetricRegistry, null, messageClientRx, redisClient, solutionClient,
                wvFactGenerationConfig,
                wvAccessControls, moduleContext, eventClientRx, cacheAdapter, s3ClientOwner, dnpContextRx);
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
     * Internal method for putting the object as input stream
     *
     * @param s3TypeEnum    s3TypeEnum
     * @param keyRelative   keyRelative
     * @param inputStream   inputStream of the object
     * @param metadata      metadata to be added to the object (the input stream passed can already have some metadata)
     *                      This will overwrite or add to the existing metadata (Pass null if no changes are needed)
     * @return Maybe of PutObjectResponse
     */
    protected Maybe<PutObjectResponse> putObjectAsInputStreamInternal(S3TypeEnum s3TypeEnum, String keyRelative,
                                                                      InputStream inputStream,
                                                                      Map<String, String> metadata) {
        return new SimpleS3MultiPartUpload(getBucketByType(s3TypeEnum),
                generateKey(s3TypeEnum, keyRelative),
                metadata,
                s3AsyncClient,
                inputStream,
                contextLogger).execute();
    }

    /**
     * This is helper function to putObjectAsInputStreamInternal
     *
     * @param s3TypeEnum                s3TypeEnum
     * @param keyRelative               keyRelative
     * @param inputStream               inputStream of the object
     * @param metadata                  metadata to be added to the object (the input stream
     *                                  passed can already have some metadata)
     *                                  This will overwrite or add to the existing metadata
     *                                  (Pass null if no changes are needed)
     * @param isModeledObject           tells whether object is modeled or unmodeled
     * @param sourcePresignedUrl        sourcePresignedUrl
     * @param destinationS3Type         destinationS3Type
     * @param destinationKeyRelative    destinationKeyRelative
     * @param processNetworkId          processNetworkId
     * @param httpClient                httpClient
     * @return Maybe of PutObjectResponse
     */
    private Maybe<PutObjectResponse> putObjectAsInputStreamInternal(S3TypeEnum s3TypeEnum,
                                                                            String keyRelative,
                                                                            InputStream inputStream,
                                                                            Map<String, String> metadata,
                                                                            boolean isModeledObject,
                                                                            String sourcePresignedUrl,
                                                                            S3TypeEnum destinationS3Type,
                                                                            String destinationKeyRelative,
                                                                            String processNetworkId,
                                                                            HttpClient[] httpClient) {
        if (enableS3BackwardCompatibility) {
            s3FileToBeCheckedOnOldPath.remove(keyRelative);
        }

        if (isModeledObject) {
            return uploadModeledObjectAsInputStreamInternal(inputStream,
                    getBucketByType(s3TypeEnum),
                    generateKey(s3TypeEnum, keyRelative), sourcePresignedUrl, destinationS3Type,
                    destinationKeyRelative, processNetworkId, httpClient).toMaybe();
        }
        return putObjectAsInputStreamInternal(destinationS3Type, destinationKeyRelative,
                inputStream, metadata);
    }

    /**
     * Sending Modelled object to S3 bucket
     *
     * @param inputStream               inputStream
     * @param bucketName                bucketName
     * @param objectKey                 objectKey
     * @param sourcePresignedUrl        sourcePresignedUrl
     * @param destinationS3Type         destinationS3Type
     * @param destinationKeyRelative    destinationKeyRelative
     * @param processNetworkId          processNetworkId as param
     * @return PutObjectResponse after inserting object in S3
     */
    private Single<PutObjectResponse> uploadModeledObjectAsInputStreamInternal(
            InputStream inputStream,
            String bucketName,
            String objectKey,
            String sourcePresignedUrl,
            S3TypeEnum destinationS3Type,
            String destinationKeyRelative,
            String processNetworkId,
            HttpClient[] httpClient) {
        return new S3MultiPartUploadWithJsonParser(bucketName,objectKey,
                new HashMap<>(),
                s3AsyncClient,
                inputStream,
                contextLogger,
                processNetworkId,
                ownerId)
                .execute()
                .toSingle()
                .onErrorResumeNext((error) -> {
                    inputStream.close();
                    contextLogger
                            .debug("CopyPresignedUrl: fetching inputstream from S3 to insert as unmodeled object");
                    return copyPresignedUrlObjectInternal(sourcePresignedUrl,
                            destinationS3Type, destinationKeyRelative, false, processNetworkId);
                });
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
        String sourceBucket = getBucketByType(sourceS3Type);
        String sourceKey = generateKey(sourceS3Type, sourceKeyRelative);
        /*
        In the case where destination and source key relative is the same
        Removing destinationKeyRelative from the s3FileToBeCheckedOnOldPath
        allows us to read from old path(without ownerId), while copying to the new path(with ownerId).
        */
        s3FileToBeCheckedOnOldPath.remove(destinationKeyRelative);
        String destinationBucket = getBucketByType(destinationS3Type);
        String destinationKey = generateKey(destinationS3Type, destinationKeyRelative);

        CopyObjectRequest.Builder copyObjectRequest = CopyObjectRequest
                .builder()
                .sourceBucket(sourceBucket)
                .sourceKey(sourceKey)
                .destinationBucket(destinationBucket)
                .destinationKey(destinationKey);

        if (StringUtils.isNotEmpty(sourceVersionId)) {
            copyObjectRequest.sourceVersionId(sourceVersionId);
        }

        var putObjectResponseCompletableFuture = s3AsyncClient.copyObject(copyObjectRequest.build())
                .thenApply((copyObjectResponse) -> PutObjectResponse.builder()
                        .eTag(copyObjectResponse.copyObjectResult().eTag())
                        .serverSideEncryption(copyObjectResponse.serverSideEncryption())
                        .versionId(copyObjectResponse.versionId())
                        .bucketKeyEnabled(copyObjectResponse.bucketKeyEnabled())
                        .checksumCRC32(copyObjectResponse.copyObjectResult().checksumCRC32())
                        .checksumCRC32C(copyObjectResponse.copyObjectResult().checksumCRC32C())
                        .checksumSHA1(copyObjectResponse.copyObjectResult().checksumSHA1())
                        .checksumSHA256(copyObjectResponse.copyObjectResult().checksumSHA256())
                        .expiration(copyObjectResponse.expiration())
                        .requestCharged(copyObjectResponse.requestCharged())
                        .ssekmsKeyId(copyObjectResponse.ssekmsKeyId())
                        .build());

        return ScheduledRxUtils.singleFromFuture(putObjectResponseCompletableFuture);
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
        HttpClient httpClient = getHttpClient();
        return readPresignedUrl(sourcePresignedUrl, httpClient).flatMap(httpResponse -> {
            int statusCode = httpResponse.statusCode();
            if (statusCode != 200) {
                String message =
                        String.format(
                                "Got back status %s when attempted to "
                                        + "read the pre-signed url object.", statusCode);
                if (StringUtils.startsWith(String.valueOf(statusCode), "5")) {
                    return Single.error(S3Exception.builder()
                            .statusCode(statusCode)
                            .message(message)
                            .awsErrorDetails(AwsErrorDetails.builder()
                                    .errorCode(getErrorCode(statusCode))
                                    .build())
                            .build());
                }
                return Single.error(new BadRequestException(message));
            }
            InputStream inputStream = httpResponse.body();
            // set the ownerId in the metadata
            Map<String, String> metadata = new HashMap<>();
            return putObjectAsInputStreamInternal(destinationS3Type,
                    destinationKeyRelative,
                    inputStream,
                    Utils.convertMetadataKeysToSnakeCase(metadata),
                    isObjectModeled, sourcePresignedUrl, destinationS3Type,
                    destinationKeyRelative,
                    processNetworkId,
                    new HttpClient[]{httpClient}).doFinally(() -> inputStream.close())
                    .toSingle();
        });
    }

    /**
     * Reads a pre-signed URL and returns the HTTP response as an input stream.
     * Only visible for unit testing.
     *
     * @param sourcePresignedUrl The pre-signed URL to read from.
     * @param httpClient httpClient
     * @return A Single containing the HTTP response as an input stream.
     */
    public Single<HttpResponse<InputStream>> readPresignedUrl(String sourcePresignedUrl, HttpClient httpClient) {
        return Single.fromCallable(() -> {
            contextLogger.debug(() -> "Copying src pre-signed URL: " + sourcePresignedUrl);
            HttpRequest request = HttpRequest.newBuilder().uri(new URI(sourcePresignedUrl)).GET().build();
            CompletableFuture<HttpResponse<InputStream>> response = httpClient
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
            return response.get();
        });
    }

    /**:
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
            s3PathComponents = List.of(keyRelative);
        }

        String delimiter = "/";
        String s3Path = String.join(delimiter, s3PathComponents);
        contextLogger.debug("GenerateKey - s3Path : {}", s3Path);
        return s3Path;
    }

    protected String generateKey(S3TypeEnum s3TypeEnum, String keyRelative) {
        return this.generateKey(s3TypeEnum, keyRelative, false);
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

    public Single<Boolean> doesObjectExistInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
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
                    .map(S3Utils::convertMetadataKeysToCamelCase)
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
     * internal implementation of putTags
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param versionId   versionId
     * @param tagsList   tags
     * @return PutObjectTaggingResponse Maybe representing object's tags
     */
    protected Single<PutObjectTaggingResponse> putTagsInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject tagsList,
            String versionId) {
        PutObjectTaggingRequest.Builder builder = PutObjectTaggingRequest.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .key(generateKey(s3TypeEnum, keyRelative))
                .tagging(getAWSTaggingFromMap(tagsList.mapTo(Map.class).get()));

        if (StringUtils.isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        return ScheduledRxUtils.singleFromFuture(s3AsyncClient.putObjectTagging(builder.build()));
    }

    private Tagging getAWSTaggingFromMap(Map<String, String> tagsList) {
        return Tagging
                .builder()
                .tagSet(tagsList
                .entrySet().stream()
                .map(t -> Tag
                        .builder()
                        .key(t.getKey())
                        .value(t.getValue())
                        .build())
                .collect(Collectors.toList())).build();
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
                && isEmpty(keyRelative)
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
                                contextLogger.debug("objectVersion: {}, equals: {}",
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
                                contextLogger.debug("deleteMarker: {}, equals: {}",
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
                            isUpdate, clientSchemaManager);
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

    protected boolean hasAccess(String keyRelative, boolean isObjectModeled, Map<String, String> metadata)
            throws Exception {
        return hasAccess(keyRelative, isObjectModeled, metadata, false);
    }

    protected boolean hasAccess(String keyRelative, boolean isObjectModeled,
                                Map<String, String> metadata, boolean isUpdate)
            throws Exception {
        metadata = removeSchemaPrefixFromMetadata(metadata);
        return wvAccessControls.hasAccess(keyRelative, convertMetadataForAccessControl(metadata),
                dnpHeaderData, isUpdate, clientSchemaManager, isObjectModeled);
    }

    protected boolean hasAccess(String keyRelative, Map<String, String> metadata, boolean isUpdate) throws Exception {
        metadata = removeSchemaPrefixFromMetadata(metadata);
        return wvAccessControls.hasAccess(keyRelative, convertMetadataForAccessControl(metadata),
                dnpHeaderData, isUpdate, clientSchemaManager);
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
        result.put(SOLUTION_ID, getSolutionIdWithFallback());
        return result;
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
        // remove PARTNER_NETWORK_NODE_ID, PARTNER_NETWORK_NODE_IDs and PROCESS_NETWORK_ID fields from metadata
        // do not remove OWNER_ID as it is part of standard metadata fields
        if (metadata.containsKey(PARTNER_NETWORK_NODE_ID)) {
            metadata.remove(PARTNER_NETWORK_NODE_ID);
        }
        if (metadata.containsKey(PARTNER_NETWORK_NODE_IDS)) {
            metadata.remove(PARTNER_NETWORK_NODE_IDS);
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

    /**
     * is delta calculation is needed
     *
     * @return if true if delta calculation is needed, else return false
     */
    protected boolean isDeltaCalculationNeeded(
            TLCustomizationCache.Customization customization,
            TLROTSchemaInfoCache.ROTSchemaInfo  rotSchemaInfo) throws Exception {
        if (Objects.nonNull(customization)) {
            JsonNode model = null;
            String modelAsString = customization.getModel();
            if (isEmpty(modelAsString)) {
                contextLogger.debug("objectModel inside customization is empty, hence will skip fact generation");
            } else {
                model = ProcessChainUtils.convertToJsonNode(modelAsString);
            }
            return ProcessChainUtils.isDeltaCalculationNeeded(customization.getBusinessRuleValidatorManager(),
                    rotSchemaInfo != null ? rotSchemaInfo.getFieldRuleValidatorManager() : null, model);
        }
        return false;
    }

    /**
     * Internal implementation to handle pipeline request to process -
     * - custom schema validation
     * - custom business rules validation
     * - generating fact message
     *
     * @param objectFromRequest      objectFromRequest
     * @param action                 action
     * @param customization          customization
     * @param rotSchemaInfo          ROT schema info
     * @param pipelineRequestContext context of the pipeline request being processed
     * @return PipelineRequestContextPack
     */
    protected Single<PipelineRequestContextPack> processPipelineRequest(
            String fullKey, JsonObject objectFromRequest, FactGenerator.Action action,
            TLCustomizationCache.Customization customization,
            TLROTSchemaInfoCache.ROTSchemaInfo rotSchemaInfo,
            PipelineRequestContext pipelineRequestContext) {


        JsonNode model;
        JsonNode objectFromRequestJson;
        // get model from customization
        String modelInString = customization.getModel();

        try {
            objectFromRequestJson = Objects.nonNull(objectFromRequest)
                    ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromRequest)
                    : ProcessChainUtils.createEmptyNode();

            model = ProcessChainUtils.convertToJsonNode(modelInString);
        } catch (Exception ex) {
            contextLogger.error("Error while converting request payload to JsonNode", ex);
            return Single.error(ex);
        }

        // build the Pipeline Context
        PipelineRequestContextPack pack = new PipelineRequestContextPack();
        pack.setContextLogger(contextLogger);

        if (action !=  FactGenerator.Action.DELETE) {
            JsonNode payloadFromRequestJson = objectFromRequestJson.get(DATA_NODE);
            pipelineRequestContext.setPayloadFromRequest(payloadFromRequestJson);
        }

        //create map with pathToAttribute:isDatameshfact value
        Map<String,Boolean> attributeMap = generateAttributeMap(model);
        contextLogger.debug("Attribute Map: {}", attributeMap);
        if (contextLogger.isDebugEnabled()) {
            contextLogger.debug("Attribute map for model {}", modelInString);
            attributeMap.forEach((key, val) -> contextLogger.debug("Key: {}, value: {}", key, val));
        }
        Boolean isAudited = ProcessChainUtils.isAudited(model);
        contextLogger.debug("BaseS3Client object level isAudited flag value is : {}", isAudited);

        Boolean isSemanticSearchEnabled = ProcessChainUtils.isSemanticSearchEnabled(model);
        contextLogger.debug("BaseS3Client object level isSemanticSearchEnabled flag value is : {}",
                isSemanticSearchEnabled);

        // get business rule validator from customization
        RuleValidatorManager ruleValidatorManager;
        if (rotSchemaInfo != null) {
            ruleValidatorManager = rotSchemaInfo.getFieldRuleValidatorManager();
        } else {
            ruleValidatorManager = customization.getBusinessRuleValidatorManager();
        }
        pipelineRequestContext.setDataModel(model);
        pipelineRequestContext.setRuleValidatorManager(ruleValidatorManager);
        pipelineRequestContext.setObjectId(fullKey);
        pipelineRequestContext.setAction(action);
        pipelineRequestContext.setAttributeVsDataMeshFlagMap(attributeMap);
        pipelineRequestContext.setIsAudited(isAudited);
        pipelineRequestContext.setSemanticSearchEnabled(isSemanticSearchEnabled);
        pipelineRequestContext.setObjectFromRequest(objectFromRequestJson);
        pack.setPipelineRequestContextList(Arrays.asList(pipelineRequestContext));

        contextLogger.debug("context: source: {}", pipelineRequestContext.getPayloadFromStore());
        contextLogger.debug("context: dest: {} ", pipelineRequestContext.getObjectFromRequest());

        WriteRequestProcessorChain writeRequestProcessorChain = new WriteRequestProcessorChain(contextLogger);
        Single<PipelineRequestContextPack> contextPackSingle = writeRequestProcessorChain.handle(pack)
                .doOnSuccess(contextPack -> {
                    contextLogger.debug("ProcessPipelineRequest: Successfully processed pipeline request");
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
                    contextLogger.debug("Adding key to attribute map:" + path);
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
                boolean nestedParentDataMeshFlag = false;
                if (attribute.get(JsonAttributes.IS_DATA_MESH_FACT) != null) {
                    nestedParentDataMeshFlag = attribute.get(JsonAttributes.IS_DATA_MESH_FACT).booleanValue();
                }
                generateAttributeMapForNestedFields(nesNesAttribute, parent, map, nestedParentDataMeshFlag);
            }
        } else {
            boolean isDatameshFact = false;
            if (attribute.get(JsonAttributes.IS_DATA_MESH_FACT) != null) {
                isDatameshFact = attribute.get(JsonAttributes.IS_DATA_MESH_FACT).booleanValue();
            }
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
     * Validates the JSON Object
     * @param jsonObject jsonObject
     * @param isPrimaryObject isPrimaryObject
     * @param solutionId solutionId
     * @param subType subType
     * @param isUpdate isUpdate
     * @return Validated Json Object
     * @throws Exception Exception
     */
    protected Try<JsonObject> validateJsonObject(JsonObject jsonObject,
                                              boolean isPrimaryObject,
                                              String solutionId,
                                              String subType,
                                              Boolean isUpdate) throws Exception {
        String schemaId = getSchemaIdFromJsonObject(jsonObject);
        int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
        String owningAppName = getOwningAppName(schemaId);
        String keyToGetSchema = getKeyToFetchSchema(owningAppName, schemaId, subType, solutionId);
        String subtypeName = getSubTypeName(owningAppName, subType);

        Schema schema = fetchSchema(keyToGetSchema, schemaVersion, subtypeName);

        return clientSchemaManager.rotCheckAndValidateData(schema, jsonObject,
                isPrimaryObject,
                solutionId, subtypeName, dnpHeaderData.getContextualOwner(), null, isUpdate);
    }

    protected String getSubTypeName(String owningAppName, String subType) {
        if (!isEmpty(subType)) {
            return owningAppName + ":" + subType;
        }
        return "";
    }

    protected String getKeyToFetchSchema(String owningAppName,
                                         String schemaId,
                                         String subType,
                                         String solutionId) {
        if (!isEmpty(subType)) {
            String subtypeName = getSubTypeName(owningAppName, subType);
            return solutionId + SchemaUtils.SUBTYPE_KEY_JOINER + subtypeName;
        }
        return schemaId;
    }

    protected String getOwningAppName(String schemaId) {
        if (StringUtils.isNotEmpty(schemaId)) {
            return schemaId.split(":")[0];
        }
        return "";
    }

    protected Schema fetchSchema(String keyToGetSchema, int schemaVersion, String subTypeName) throws Exception {
        clientSchemaManager.setRedisClient(redisClient.init().blockingGet());
        clientSchemaManager.setEventClientRx(eventClientRx);
        contextLogger.debug("BaseS3Client.fetchSchema keyToGetSchema:{}, schemaVersion:{}, subTypeName:{}",
                keyToGetSchema, schemaVersion, subTypeName);

        return isEmpty(subTypeName)
                ? fetchSchemaByVersion(keyToGetSchema, schemaVersion)
                : fetchSchemaWithoutVersion(keyToGetSchema, schemaVersion);
    }

    private Schema fetchSchemaByVersion(String keyToGetSchema, int schemaVersion) throws Exception {
        contextLogger.debug("BaseS3Client.fetchSchemaByVersion keyToGetSchema:{}, schemaVersion:{}",
                keyToGetSchema, schemaVersion);
        return clientSchemaManager
                .getSchema(keyToGetSchema, schemaVersion)
                .orElseThrow(() -> schemaNotFoundException(keyToGetSchema, schemaVersion));
    }

    private Schema fetchSchemaWithoutVersion(String keyToGetSchema, int schemaVersion) throws Exception {
        contextLogger.debug("BaseS3Client.fetchSchemaWithoutVersion keyToGetSchema:{}, schemaVersion:{}",
                keyToGetSchema, schemaVersion);
        Schema schema = clientSchemaManager.getSchema(keyToGetSchema);
        if (schema == null) {
            throw schemaNotFoundException(keyToGetSchema, schemaVersion);
        }
        return schema;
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
                            dnpHeaderData, false, clientSchemaManager)) {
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

    protected String getAgentId() {
        return tokenClient.getAgentId();
    }

    /**
     * Publish fact message using MessageClientRx
     *
     * @param factMessage factMessage
     * @return Completable
     * @throws WvClientException in case of MessageClientRx is not initialized
     */
    public Completable publishFactMessageRx(DatameshPipelineManagerDataMeshFactV6 factMessage)
            throws WvClientException {
        if (messageClientRx == null) {
            String message = "Unable to publish fact message: MessageClientRx passed to S3ClientRx instance is null";
            contextLogger.info(message);
            throw new WvClientException(message);
        }
        contextLogger.debug("Publishing factMessage:{}", factMessage);
        String factId = factMessage.getId();
        var messageType = ProcessChainUtils.getDatameshFactMessageType(messageClientRx);
        Completable publishFactCompletable = this.messageClientRx.publishFact(messageType, factMessage)
                .doOnComplete(() -> {
                    contextLogger.debug("DATA_MESH_PUBLISH: BaseS3Client: Successfully published fact message, "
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
        contextLogger.debug("fallbackWithExceptionHandling checking isS3FileToBeCheckedOnOldPath: {}",
                isS3FileToBeCheckedOnOldPath);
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
     * Get subType from jsonObject
     *
     * @param jsonObject jsonObject
     * @return subType
     */
    protected String getSubtypeFromJsonObject(JsonObject jsonObject) {

        return jsonObject.getString(SUBTYPE);
    }

    /**
     * prepare PipelineRequestContext for validation of subType field
     * @param fullKey fullKey
     * @param objectFromRequest objectFromRequest
     * @param objectFromStore objectFromStore
     * @param action action
     * @param keyRelative keyRelative
     * @param solutionId solutionId
     * @return PipelineRequestContext
     * @throws Exception exception
     */
    public Single<PipelineRequestContext> preparePipelineRequestContext(String fullKey,
                                                                       JsonObject objectFromRequest,
                                                                       JsonObject objectFromStore,
                                                                       FactGenerator.Action action,
                                                                       String keyRelative,
                                                                       String solutionId) {


        String schemaId = null;
        String subType = null;
        int schemaVersion = 0;
        String subTypeFromStoredObject = null;

        JsonNode objectFromRequestJson = null;
        JsonNode objectFromStoreJson = null;
        try {
            objectFromRequestJson = Objects.nonNull(objectFromRequest)
                    ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromRequest)
                    : ProcessChainUtils.createEmptyNode();
            objectFromStoreJson = Objects.nonNull(objectFromStore)
                    ? ProcessChainUtils.convertToJsonNodeFromJsonObject(objectFromStore)
                    : ProcessChainUtils.createEmptyNode();
        } catch (Exception e) {
            return Single.error(new BadRequestException("Failed to parse request json {}", e));
        }
        JsonNode payloadFromRequestJson;
        JsonNode payloadFromStoreJson;
        subType = getSubtypeFromJsonObject(objectFromRequest);

        if (action == FactGenerator.Action.UPDATE) {
            subTypeFromStoredObject = getSubtypeFromJsonObject(objectFromStore);
            // Compare the subtypes and throw a BadRequestException
            // if they are not equal
            if (!Objects.equals(subType, subTypeFromStoredObject)) {
                return Single.error(new BadRequestException("Invalid subType=\""
                        + subType
                        + "\" for key="
                        + keyRelative
                        + " : must be same as the previous one"));
            }
        }

        if (action == FactGenerator.Action.DELETE) {
            if (objectFromStore == null) {
                String message = "ProcessPipelineRequest: Object from store is null for action: " + action.toString();
                contextLogger.error(message);
                return Single.error(new BadRequestException(message));
            }
            try {
                schemaId = getSchemaIdFromJsonObject(objectFromStore);
                schemaVersion = getSchemaVersionFromJsonObject(objectFromStore);
            } catch (BadRequestException e) {
                return Single.error(new BadRequestException("jsonObject or schemaId/schemaVersion in "
                        + "jsonObject is null"));
            }

            payloadFromRequestJson = ProcessChainUtils.createEmptyNode();
            payloadFromStoreJson = objectFromStoreJson.get(DATA_NODE);
        } else {
            if (action == FactGenerator.Action.UPDATE && objectFromStore == null) {
                String message = "ProcessPipelineRequest: Object from store is null for action: " + action.toString();
                contextLogger.error(message);
                return Single.error(new BadRequestException(message));
            }
            if (objectFromRequest == null) {
                String message = "ProcessPipelineRequest: Object from request is null for action: " + action.toString();
                contextLogger.error(message);
                return Single.error(new BadRequestException(message));
            }
            try {
                schemaId = getSchemaIdFromJsonObject(objectFromRequest);
                schemaVersion = getSchemaVersionFromJsonObject(objectFromRequest);
            } catch (BadRequestException e) {
                return Single.error(new BadRequestException("jsonObject or schemaId/schemaVersion in "
                        + "jsonObject is null"));
            }
            subType = getSubtypeFromJsonObject(objectFromRequest);
            payloadFromRequestJson = objectFromRequestJson.get(DATA_NODE);
            payloadFromStoreJson = objectFromStoreJson.has(DATA_NODE)
                    ? objectFromStoreJson.get(DATA_NODE)
                    : ProcessChainUtils.createEmptyNode();
        }

        //Checking isLargePayload
        Boolean isLargeObject;
        int payloadSize = objectFromRequestJson.toString().getBytes(UTF_8).length;
        contextLogger.debug("objectFromRequestJson:{}, payloadSize:{}", objectFromRequestJson, payloadSize);
        if (payloadSize >= 512000) {
            isLargeObject = true;
        } else {
            isLargeObject = false;
        }

        String reasonForChange = "";
        String onBehalfOfApplication = StringUtils.isNotEmpty(contextualOwner) && !contextualOwner.equals(ownerId)
                ? application
                : "";
        PipelineRequestContext pipelineRequestContext = PipelineRequestContext.builder()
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
                .setIsLargeObject(isLargeObject)
                .setSubType(subType)
                .setSolutionId(solutionId)
                .build();

        return Single.just(pipelineRequestContext);
    }

    /**
     * Validates the subType field against schema for each {@link PipelineRequestContext} in the {@code contextMap}.
     * @param pipelineRequestContextPack {@link PipelineRequestContextPack} to return after validation
     * @param contextLogger the {@link ContextLogger} to use for logging
     * @param clientSchemaManager clientSchemaManager
     * @return {@link Single} of {@link PipelineRequestContextPack}
     */
    public Single<PipelineRequestContext> validateSubTypeField(PipelineRequestContext
                                                                           pipelineRequestContextPack,
                                                                   ContextLogger contextLogger,
                                                               ClientSchemaManager clientSchemaManager) {
        return SubTypeUtils.validateSubTypeFieldAgainstSchema(List.of(pipelineRequestContextPack),
                                contextLogger, clientSchemaManager, null)
                .andThen(Single.defer(() -> Single.just(pipelineRequestContextPack)));
    }

    /**
     * Retrieves ROT schema info based on the provided parameters.
     *
     * @param solutionId the solution ID
     * @param schemaId the schema ID
     * @param subType the subtype
     * @param isPrimaryObjectType flag indicating if the schema is of primary object type
     * @param contextLogger the context logger
     * @return a Single emitting an Optional containing the ROT schema info if found, or empty if not
     */
    protected Single<Optional<TLROTSchemaInfoCache.ROTSchemaInfo>> getROTSchemaInfo(
            String solutionId, String schemaId, String subType, boolean isPrimaryObjectType,
            ContextLogger contextLogger) {
        contextLogger.debug("getROTSchemaInfo solutionId:{}, schemaId:{}, subType:{}, isPrimaryObjectType:{}",
                solutionId, schemaId, subType, isPrimaryObjectType);
        if (isPrimaryObjectType) {
            return redisClient.init()
                    .flatMap(client -> tlrotSchemaInfoCache.getROTSchemaInfo(
                            solutionId, List.of(Pair.of(schemaId, subType)), client, contextLogger))
                    .map(rotSchemaInfoMap -> rotSchemaInfoMap.values().stream().findFirst())
                    .onErrorResumeNext(throwable -> {
                        contextLogger.error("Error fetching ROT schema info: {}", throwable.getMessage());
                        return Single.error(throwable);
                    });
        } else {
            return Single.just(Optional.empty());
        }
    }

    /**
     * Get versionId of S3
     * @param s3TypeEnum s3TypeEnum
     * @param s3Options s3Options
     * @return version id
     */
    protected String getVersionId(S3TypeEnum s3TypeEnum, S3Options s3Options) {
        return isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                && s3Options.getVersionId() != null
                ? s3Options.getVersionId()
                : null;
    }

    protected Completable lockEntryInMemcacheForOptimisticLocking(S3Options s3Options,
                                                                  S3TypeEnum s3TypeEnum,
                                                                  String keyRelative,
                                                                  AtomicReference<String>
                                                                          cacheKeyForOptimisticLocking) {
        if (s3Options != null
                && s3Options.getEnableOptimisticLocking()) {
            return Single.just(OPTIMISTIC_LOCK_PREFIX
                            + generateKey(s3TypeEnum, keyRelative))
                    .flatMap(s3AbsolutePathKey -> MemCacheKey
                            .genHashKeyStringSHA512(s3AbsolutePathKey, contextLogger))
                    .flatMap(optimisticLockKey -> lockCacheKey(optimisticLockKey,
                            OPTIMISTIC_LOCKING_EXPIRY_TIMEOUT)
                            .doOnSuccess(result -> {
                                Throwable throwable = result.getThrowable();
                                if (Objects.nonNull(throwable)) {
                                    if (throwable instanceof CacheException
                                            && throwable.getCause() instanceof LockAcquisitionException) {
                                        throwOLEOnFailToAcquireMemcacheLock(keyRelative, optimisticLockKey, throwable);
                                    } else {
                                        throw CacheExceptionUtils.toDnpException(throwable);
                                    }
                                }
                                cacheKeyForOptimisticLocking.set(optimisticLockKey);
                            })).ignoreElement();
        } else {
            contextLogger.debug("S3_OPTIMISTIC_LOCKING: disabled");
            return Completable.complete();
        }
    }

    protected Single<CacheInvalidator.Result> lockCacheKey(String cacheKey, int expiryTime) {
        contextLogger.debug("Attempting to acquire lock on cache key {}, "
                + "with expiry time for locking {}", cacheKey, expiryTime);
        return cacheAdapter.getCacheInvalidator()
                .lockKey(cacheAdapter.getMemcachedClient(), cacheKey, expiryTime);
    }

    private void throwOLEOnFailToAcquireMemcacheLock(String keyRelative,
                                                     String cacheKey,
                                                     Throwable th) throws OptimisticLockingException {
        contextLogger.error(String.format("S3_OPTIMISTIC_LOCKING: "
                        + "Unable to acquire memcache lock "
                        + "for cacheKey: %s",
                cacheKey), th);
        throw new OptimisticLockingException(String.format(
                "The S3 Object %s you are attempting to update is currently locked, "
                        + "and being updated by another transaction. "
                        + "Please re-read this object and "
                        + "retry this transaction after some time.", keyRelative), th);
    }

    protected Single<CacheInvalidator.Result> invalidateCacheKey(String cacheKey) {
        return cacheAdapter.getCacheInvalidator()
                .invalidateKey(cacheAdapter.getMemcachedClient(), cacheKey)
                .doOnSuccess(r -> contextLogger.debug("Cache invalidated for cacheKey {} at {}",
                        cacheKey, new Date().getTime()))
                .doOnError(r ->
                        contextLogger.debug(String.format("Cache invalidation failed for cacheKey {} "
                                + "with error {}", cacheKey, r.getMessage()), r));
    }

    protected Map<String, String> validateDataVersionForOptimisticLocking(String keyRelative,
                                                                          JsonObject jsonObjectToBePersisted,
                                                                          Map<String, String> metadataOfStoredObject)
            throws OptimisticLockingException, BadRequestException {

        Integer requestedDataVersion = getDataVersionFromRequestedJsonObject(jsonObjectToBePersisted) + 1;
        Integer storedDataVersion = getDataVersionFromStoredObjMetadata(metadataOfStoredObject);

        if (requestedDataVersion <= storedDataVersion) {
            throwOLEOnDataVersionMismatch(keyRelative, storedDataVersion, requestedDataVersion);
        }
        contextLogger.debug("S3_OPTIMISTIC_LOCKING: S3 Key Relative: {}, "
                        + "New Data Version: {}, "
                        + "Existing Data Version: {}", keyRelative,
                requestedDataVersion, storedDataVersion);
        jsonObjectToBePersisted.put(DATA_VERSION, requestedDataVersion);
        return metadataOfStoredObject;
    }

    private Integer getDataVersionFromRequestedJsonObject(JsonObject jsonObject) throws BadRequestException {
        try {
            Integer dataVersionFromRequestedObject = jsonObject.getInteger(DATA_VERSION);
            if (dataVersionFromRequestedObject == null) {
                return 0;
            } else {
                return dataVersionFromRequestedObject;
            }
        } catch (ClassCastException ex) {
            /***
             * This value is set by the application, if its being set incorrectly,
             * the transaction needs to be disrupted, so that it can be corrected.
             */
            contextLogger.error("S3_OPTIMISTIC_LOCKING: Error occurred when fetching "
                    + "the data version from jsonObject", ex);
            throw new BadRequestException(ex.getMessage(), ex);
        }
    }

    private Integer getDataVersionFromStoredObjMetadata(Map<String, String> metadata) {
        try {
            Integer dataVersionFromMetadata = Integer.valueOf(metadata.get(DATA_VERSION));
            if (dataVersionFromMetadata == null) {
                return 0;
            } else {
                return dataVersionFromMetadata;
            }
        } catch (Exception ex) {
            /***
             * For any dirty value for dataVersion existing on historically stored s3 objects,
             * recover and repair dataVersion by defaulting to zero.
             */
            contextLogger.debug("S3_OPTIMISTIC_LOCKING: Unable to fetch data version from existing object"
                    + " defaulting it to zero", ex);
            return 0;
        }
    }

    private void throwOLEOnDataVersionMismatch(String keyRelative,
                                               Integer storedDataVersion,
                                               Integer requestedDataVersion) throws OptimisticLockingException {
        String errMsg = String.format("The S3 Object %s being written with dataVersion %d"
                        + " has already been persisted by another transaction with dataVersion %d."
                        + " Please re-read the object, and persist it with the correct data.",
                keyRelative, requestedDataVersion, storedDataVersion);
        contextLogger.error("S3_OPTIMISTIC_LOCKING: " + errMsg);
        throw new OptimisticLockingException(errMsg);
    }

    protected void initializeDataVersionForCreate(JsonObject jsonObject, S3Options s3Options) {
        if (s3Options != null && s3Options.getEnableOptimisticLocking()) {
            jsonObject.put(DATA_VERSION, 1);
        }
    }

    /**
     * Internal method to get modeled object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return JsonObject
     */
    protected Single<JsonObject> getModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative, String versionId) {
        return getObjectInternal(s3TypeEnum, keyRelative, versionId)
                .map(getObjectResponse -> S3Utils
                        .convertGetResponseToJsonObject(contextLogger, getObjectResponse));
    }

    protected Single<JsonObject> getModeledObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getModeledObjectInternal(s3TypeEnum, keyRelative, null);
    }

    protected Completable authorizeByS3ClientOwner(String... keys) {
        for (String key : keys) {
            if (key.startsWith("http")) {

                if (s3ClientOwner != null
                        && key.startsWith("http")
                        && !key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + s3ClientOwner + "/")) {
                    return Completable.error(new
                            AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                } else if (s3ClientOwner == null
                        && Arrays.stream(S3ClientOwner.values())
                        .filter(x -> key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + x + "/"))
                        .findFirst().isPresent()) {
                    return Completable.error(
                            new AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                }

            } else {
                if (s3ClientOwner != null
                        && !key.startsWith(s3ClientOwner + "/")) {
                    return Completable.error(new
                            AccessDeniedException("S3 client owner doesn't match with keyRelative prefix: " + key));
                } else if (s3ClientOwner == null
                        && Arrays.stream(S3ClientOwner.values())
                        .filter(x -> key.startsWith(x + "/"))
                        .findFirst().isPresent()) {
                    return Completable.error(
                            new AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                }
            }
        }
        return Completable.complete();
    }

    /**
     * Authorization of the incoming write request to S3.
     *
     * @param jsonObject - incoming object
     * @param existingObject - existing object if applicable
     * @param operation - type of s3 operation
     * @param keys - s3 relative key
     * @return incoming object
     */
    protected Single<JsonObject> authorizeByS3ClientOwner(JsonObject jsonObject, JsonObject existingObject,
                                                        WorldviewWorkflowHelper.S3WriteOperation operation,
                                                        String... keys) {
        for (String key : keys) {
            if (key.startsWith("http")) {
                if (s3ClientOwner != null
                        && key.startsWith("http")
                        && !key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + s3ClientOwner + "/")) {
                    return Single.error(new
                            AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                } else if (s3ClientOwner == null
                        && Arrays.stream(S3ClientOwner.values())
                        .anyMatch(x ->
                                key.contains(OWNER_ID_IN_PRESIGNEDURL + ownerId + "/" + x + "/"))) {
                    return Single.error(
                            new AccessDeniedException(AUTHORIZE_S3_CLIENT_OWNER_ERR_MSG + key));
                }
            } else {
                if (key.contains(S3ClientOwner.TRACELINK_TWF.toString())) {
                    if (s3ClientOwner != null && !key.startsWith(s3ClientOwner + "/")) {
                        return Single.error(new AccessDeniedException("S3 client owner "
                                + "doesn't match with keyRelative prefix: " + key));
                    } else if (s3ClientOwner == null) {
                        return WorldviewWorkflowHelper.validateTransactionWorkflow(jsonObject,
                                existingObject, operation, key, contextLogger);
                    }
                }
            }
        }
        return Single.just(existingObject);
    }

    /**
     * Internal method to put modeled object
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @param update      update
     * @return PutObjectResponse
     */
    protected Single<PutObjectResponse> putModeledObjectInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject originalJsonObject,
            boolean update,
            JsonObject objectFromStore,
            String s3ETag) {
        WorkflowS3Adapter workflowS3Adapter = createWorkflowWorldviewAdapter(s3TypeEnum);
        CommonConditionV1 condition = new CommonConditionV1();
        AtomicBoolean isWorkflowObject = new AtomicBoolean(false);
        var bypassWorkflow = WorldviewWorkflowHelper.bypassWorkflow(dnpContextRx);
        var workflowDataBlob = new WorkflowData();
        if (StringUtils.isEmpty(originalJsonObject.getString(JsonAttributes.WORKFLOW_SUB_STATE))) {
            originalJsonObject.remove(JsonAttributes.WORKFLOW_SUB_STATE);
        }
        JsonObject modifiedJsonObject = originalJsonObject;
        return WorldviewWorkflowHelper.getSubWorkflowAndVersionAndOwner(this.dnpContextRx,
                        modifiedJsonObject, this.redisClient, bypassWorkflow)
                .flatMap(subWorkflowVersionOwner -> {
                    WorkflowState fromState;
                    if (update) {
                        fromState = new WorkflowState()
                                .withBaseState(objectFromStore
                                        .getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                .withSubState(objectFromStore
                                        .getString(JsonAttributes.WORKFLOW_SUB_STATE));
                    } else {
                        fromState = new WorkflowState()
                                .withBaseState(BEGIN_STATE);
                    }
                    condition.withId(modifiedJsonObject.getString("id"))
                            .withData(new Data()
                                    .withObjectType(modifiedJsonObject.getString(JsonAttributes.OBJECT_TYPE))
                                    .withPayloadRef(modifiedJsonObject.toString())
                                    .withToState(new WorkflowState()
                                            .withBaseState(modifiedJsonObject
                                                    .getString(JsonAttributes.WORKFLOW_BASE_STATE))
                                            .withSubState(modifiedJsonObject
                                                    .getString(JsonAttributes.WORKFLOW_SUB_STATE)))
                                    .withFromState(fromState));
                    if (Objects.nonNull(objectFromStore)) {
                        condition.getAdditionalProperties().put(JsonAttributes.TRANSACTION_DETAILS,
                                objectFromStore.getJsonObject(JsonAttributes.TRANSACTION_DETAILS));
                    }
                    condition.getAdditionalProperties().put(ROUTE_OWNER_ID, subWorkflowVersionOwner.getRight());
                    Pair<String, String> subWorkflowAndVersion = Pair.of(
                            subWorkflowVersionOwner.getLeft(), subWorkflowVersionOwner.getMiddle());
                    isWorkflowObject.set(StringUtils.isNotEmpty(subWorkflowAndVersion.getRight()));
                    if (isWorkflowObject.get() && s3ClientOwner != S3ClientOwner.TRACELINK_TWF) {
                        if (update) {
                            return WorldviewWorkflowHelper.processWorkflow(modifiedJsonObject,
                                            this.dnpContextRx, bypassWorkflow, condition, workflowS3Adapter,
                                            this.redisClient, keyRelative, subWorkflowAndVersion, workflowDataBlob)
                                    .toSingleDefault(modifiedJsonObject);
                        } else {
                            return WorldviewWorkflowHelper.beginTransition(modifiedJsonObject.encode().get(),
                                            this.dnpContextRx, bypassWorkflow, condition, this.redisClient,
                                            subWorkflowAndVersion, workflowDataBlob)
                                    .map(transitionedJsonObject -> JsonObject.fromJson(transitionedJsonObject)
                                            .get());
                        }
                    } else {
                        return Single.just(modifiedJsonObject);
                    }
                })
                .flatMap(jsonObject -> putObjectIntoS3(s3TypeEnum, keyRelative, modifiedJsonObject, update,
                        objectFromStore, jsonObject, s3ETag))
                .flatMap(result -> {
                    if (isWorkflowObject.get()) {
                        return getModeledObjectInternal(s3TypeEnum, keyRelative)
                                .flatMap(writtenJsonObject -> {
                                    workflowS3Adapter.setData(writtenJsonObject);
                                    return WorldviewWorkflowHelper.processTransition(condition, bypassWorkflow,
                                                    dnpContextRx, workflowS3Adapter, redisClient,
                                                    WorldviewWorkflowHelper.getObjectTypeFromJson(dnpContextRx,
                                                            writtenJsonObject), workflowDataBlob, s3ClientOwner)
                                            .map(updatedObject -> Pair.of(result, updatedObject));
                                });
                    } else {
                        return Single.just(Pair.of(result, new JsonObject()));
                    }
                })
                .flatMap(pair -> {
                    if (pair.getRight().getMap().isEmpty()
                            || Objects.equals(pair.getRight().getMap(), modifiedJsonObject.getMap())) {
                        return Single.just(pair.getLeft());
                    } else {
                        return putObjectIntoS3(s3TypeEnum, keyRelative, modifiedJsonObject, update,
                                objectFromStore, pair.getRight(), s3ETag);
                    }
                });

    }

    /**
     * Retrieves a document from S3
     *
     * @param s3TypeEnum          The S3 type.
     * @param s3DocumentKeyRelative The S3 document key.
     * @return Maybe containing the document content.
     */
    protected Maybe<String> getSearchTermsFromS3(S3TypeEnum s3TypeEnum, String s3DocumentKeyRelative) {
        return dnpContextRx.worldview().s3()
                .getUnmodeledObjectAsBase64Encoded(s3TypeEnum, s3DocumentKeyRelative)
                .doOnSuccess(doc -> contextLogger.debug("Fetched document from S3: " + s3DocumentKeyRelative))
                .doOnError(err -> contextLogger.error("Unable to fetch document from S3 for search terms "
                        + "with key: {}", s3DocumentKeyRelative, err));
    }

    protected Single<PutObjectResponse> indexIntoOpensearch(ElasticsearchClientRx elasticsearchClientRx,
                                                            ESIndexTypeEnum esIndexTypeEnum,
                                                            JsonObject jsonObject,
                                                            PutObjectResponse res) {
        ElasticsearchClientRxImpl elasticsearchClientRxImpl =
                getElasticsearchClientRxImplInstance(elasticsearchClientRx);
        return elasticsearchClientRxImpl.indexForICS(esIndexTypeEnum, List.of(jsonObject.toString()),
                        DocWriteRequest.OpType.INDEX, ESApiVersionEnum.V1)
                .flatMap(indexResponse -> Single.just(res));
    }

    ElasticsearchClientRxImpl getElasticsearchClientRxImplInstance(ElasticsearchClientRx elasticsearchClientRx) {
        ElasticsearchClientRxImpl elasticsearchClientRxImpl;
        if (elasticsearchClientRx instanceof ElasticsearchClientRx) {
            elasticsearchClientRxImpl = (ElasticsearchClientRxImpl) elasticsearchClientRx;
        } else {
            elasticsearchClientRxImpl = null;
            throw new IllegalStateException("The Elasticsearch Client Impl needs to be passed in "
                    + "order to index the data into opensearch");
        }
        return elasticsearchClientRxImpl;
    }

    protected Completable sendRequestToDeciderHandler(S3TypeEnum s3TypeEnum, String s3DocKeyRelative,
                                                      String s3ObjectKeyRelative, String s3ETag) {

        return Single.fromCallable(() -> OBJECT_MAPPER.readValue(s3ETag, String.class))
                .map(s3ETagActual -> {
                    // Build Data
                    com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.Data data =
                            new com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.Data();
                    data.setS3BucketType(s3TypeEnum.toString());
                    data.setS3DocumentKeyRelative(s3DocKeyRelative);
                    data.setS3ModeledObjectETag(s3ETag);
                    data.setS3ModeledObjectKeyRelative(s3ObjectKeyRelative);

                    // Build Top-level Object
                    OpensearchManagerDocumentObjectTypeDefinitionV1 message =
                            new OpensearchManagerDocumentObjectTypeDefinitionV1();
                    message.setId(Guid.type1());
                    message.setData(data);
                    return message;
                })
                .flatMapCompletable(message -> {
                    String appName = moduleContext.getApplicationName();
                    String serviceName = appName + ":" + appName + "-document-object-service";
                    return dnpContextRx.transport().messages()
                            .sendRequest("opensearch-manager:document-object-message-type:v1",
                                    serviceName, message, new MessageOptions().withPartitionGroupConfiguration(
                                            new PartitionGroupConfiguration().withPartitionKey(s3ObjectKeyRelative)));
                })
                .doOnComplete(() -> contextLogger.debug("document object message successfully published."))
                .doOnError(throwable ->
                        contextLogger.error("Error while publishing the document object message.", throwable));
    }

    /**
     * Creates a worldview client to read an existing object
     * @param s3TypeEnum  bucket type
     * @return WorkflowS3Adapter
     */
    public WorkflowS3Adapter createWorkflowWorldviewAdapter(S3TypeEnum s3TypeEnum) {
        return new WorkflowS3Adapter(s3TypeEnum) {
            @Override
            public Single<String> readWorkflowObject(String objectIdentifier) {
                return getModeledObject(s3TypeEnum, objectIdentifier, null)
                        .toSingle(JsonObject.fromJson(WorldviewWorkflowHelper.getBeginStateJson()).get())
                        .map(JsonObject::toString);
            }

            @Override
            public String getWrittenPayload(CommonConditionV1 condition) {
                var jsonObjectString = jsonObject.toString();
                if (jsonObjectString.contains(condition.getId())) {
                    return jsonObjectString;
                } else {
                    throw new NoSuchElementException("No value in record present for workflow condition:"
                            + condition.getId());
                }
            }
        };
    }

    /**
     * Saves a Json payload into S3 if it's valid.
     *
     * @param s3TypeEnum         Bucket type
     * @param keyRelative        Key for the object
     * @param originalJsonObject Object changes from request
     * @param update             true if an update instead of create
     * @param objectFromStore    Object as currently written in datastore
     * @param jsonObject         Object changes to save
     * @return PutObjectResponse
     * @throws BadRequestException For invalid request
     */
    private Single<PutObjectResponse> putObjectIntoS3(
            S3TypeEnum s3TypeEnum, String keyRelative, JsonObject originalJsonObject, boolean update,
            JsonObject objectFromStore, JsonObject jsonObject, String s3ETag) throws BadRequestException,
            WvClientException {
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        String schemaId = getSchemaIdFromJsonObject(jsonObject);
        String subType = getSubtypeFromJsonObject(jsonObject);
        int schemaVersion = getSchemaVersionFromJsonObject(jsonObject);
        AtomicBoolean processNetworkIdExistsInSchema = new AtomicBoolean(false);
        AtomicBoolean currentStateExistsInSchema = new AtomicBoolean(false);
        AtomicBoolean isModifiedByAgent = new AtomicBoolean(false);
        AtomicReference<TLCustomizationCache.Customization> customization =
                new AtomicReference<>(null);
        AtomicReference<TLROTSchemaInfoCache.ROTSchemaInfo> rotSchemaInfo =
                new AtomicReference<>(null);
        AtomicReference<PipelineRequestContext> pipelineRequestContext =
                new AtomicReference<>(null);

        FactGenerator.Action actionForContext;
        if (update) {
            actionForContext = FactGenerator.Action.UPDATE;
        } else {
            actionForContext = FactGenerator.Action.CREATE;
        }
        // fetch schemas, models and business rules from Redis
        io.micrometer.core.instrument.Timer.Sample customizationSample = Timer.start();
        Single<PutObjectResponse> putObjectResponseSingle =
                preparePipelineRequestContext(fullKey, originalJsonObject, objectFromStore,
                        actionForContext, keyRelative, getSolutionId())
                        .map(prc -> {
                            pipelineRequestContext.set(prc);
                            return prc;
                        })
                        .flatMap(pipelineRequestContext1 ->
                                validateSubTypeField(pipelineRequestContext1, contextLogger, clientSchemaManager))
                        .flatMap(prc -> getLatestCustomizationFromRedis(getSolutionId(),
                                schemaId, this.eventClientRx, subType))
                        .map(customizationFromRedis -> {
                            customizationFromRedis.ifPresent(customization::set);
                            return customization;
                        })
                        .flatMap(customizationRef -> getROTSchemaInfo(getSolutionId(),
                                schemaId, subType, customizationRef.get() != null
                                        && customizationRef.get().isPrimaryObjectType(),
                                contextLogger))
                        .map(rotSchemaInfoRedis -> {
                            rotSchemaInfoRedis.ifPresent(rotSchemaInfo::set);
                            return rotSchemaInfo;
                        })
                        .doOnSuccess(c -> {
                            recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample,
                                    null);
                            recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, null);
                        })
                        .onErrorResumeNext(e -> {
                            contextLogger.error("Failed to retrieve customizations / ROT from Redis", e);
                            recordTimerMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, customizationSample,
                                    e);
                            recordCounterMetricData(S3MetricsEnum.GET_AND_PROCESS_CUSTOMIZATION, e);
                            return Single.error(e);
                        })
                        .map(c -> {
                            // check if schema has the processNetworkId
                            Schema schema = clientSchemaManager.getSchema(schemaId, schemaVersion).isEmpty()
                                    ? null : clientSchemaManager.getSchema(schemaId, schemaVersion).get();
                            contextLogger.debug("s3AccessControl: schemaId: {}, schemaVersion: {}", schemaId,
                                    schemaVersion);
                            if (Objects.nonNull(schema) && Objects.nonNull(schema.getDataNode())
                                    && schema.getDataNode().get(PROPERTIES_NODE) != null
                                    && schema.getDataNode().get(PROPERTIES_NODE).get(PROCESS_NETWORK_ID) != null) {
                                contextLogger.debug("ProcessNetworkId field is found in schema");
                                processNetworkIdExistsInSchema.set(true);
                            }
                            if (Objects.nonNull(schema) && Objects.nonNull(schema.getDataNode())
                                    && schema.getDataNode().get(PROPERTIES_NODE) != null
                                    && schema.getDataNode().get(PROPERTIES_NODE).get(CURRENT_STATE) != null) {
                                contextLogger.debug("currentState field is found in schema");
                                currentStateExistsInSchema.set(true);
                            }
                            if (Objects.nonNull(schema) && Objects.nonNull(schema.getSchemaNode())
                                    && schema.getSchemaNode().get(PROPERTIES_NODE) != null) {
                                JsonNode schemaPropertiesNode = schema.getSchemaNode().get(PROPERTIES_NODE);
                                if (schemaPropertiesNode.get(CREATED_BY_AGENT_ID) != null
                                        && schemaPropertiesNode.get(LAST_UPDATED_BY_AGENT_ID) != null) {
                                    contextLogger.debug("createdByAgentId field is found in schema");
                                    contextLogger.debug("lastUpdatedByAgentId field is found in schema");
                                    isModifiedByAgent.set(true);
                                }
                            }
                            return validateJsonObject(jsonObject,
                                    customization.get() != null
                                            && customization.get().isPrimaryObjectType(),
                                    getSolutionId(), subType, update).get();
                        }).map(modifiedJsonObject -> {
                            contextLogger.debug("modified json payload {}", modifiedJsonObject);
                            jsonObject.clear().mergeIn(modifiedJsonObject, true);
                            return S3Utils.extractMetadataFromJsonObject(jsonObject);
                        }).map(metadata -> {
                            String owningAppName = getOwningAppName(schemaId);
                            //We've faced an issue here by passing subType where base schema changes werent
                            // reflected in schema.
                            //hence setting the subtype as null as we're interested only in base schema for
                            // access control.
                            String keyToGetSchema = getKeyToFetchSchema(owningAppName, schemaId, null,
                                    getSolutionId());
                            Schema schema = fetchSchema(keyToGetSchema, schemaVersion, null);
                            return filterPartnerNetworkFieldsFromMetadata(metadata, schema);
                        }).map(metadata -> S3Utils.transformMetadata(contextLogger, metadata,
                                processNetworkIdExistsInSchema, currentStateExistsInSchema, isModifiedByAgent,
                                jsonObject, objectFromStore, update, keyRelative, ownerId,
                                contextualOwner, processNetworkId, getUserId(), getAgentId()))
                        // get byte array of the object to store on S3
                        .flatMap(metadataToS3 -> {
                            if (!hasAccess(keyRelative, true, metadataToS3, update)) {
                                throw accessDeniedException();
                            }
                            byte[] bytes = jsonObject.toBytes().get();
                            boolean isDeltaCalculationNeeded = isDeltaCalculationNeeded(customization.get(),
                                    rotSchemaInfo.get());
                            contextLogger.debug("Delta calculation needed:" + isDeltaCalculationNeeded);
                            FactGenerator.Action action;
                            // if an update operation check for PARTNER_NODE_ID & PROCESS_NETWORK_ID immutability
                            if (update) {
                                action = FactGenerator.Action.UPDATE;
                                // throw an exception if the request has a different PARTNER_NODE_ID
                                //fkPartnerNetworkNodeId can't be modified.
                                String partnerNodeIdInRequest = jsonObject.getJsonObject(DATA_NODE)
                                        .getString(PARTNER_NETWORK_NODE_ID);
                                String partnerNodeIdInObject = objectFromStore
                                        .getJsonObject(DATA_NODE)
                                        .getString(PARTNER_NETWORK_NODE_ID);
                                if ((partnerNodeIdInRequest == null
                                        && partnerNodeIdInObject != null)
                                        || (StringUtils.isNotEmpty(partnerNodeIdInRequest)
                                        && StringUtils.isNotEmpty(partnerNodeIdInObject)
                                        && !partnerNodeIdInRequest.equals(partnerNodeIdInObject))) {
                                    return Single.error(new BadRequestException(PARTNER_NETWORK_NODE_ID
                                            + " is immutable field and the value of this field has been set"
                                            + " and cannot be updated"));
                                }

                                //fkPartnerNetworkNodeIds once set cannot be removed.
                                JsonArray partnerNodeIdsInRequest = (JsonArray) jsonObject
                                        .getJsonObject(DATA_NODE)
                                        .getValue(PARTNER_NETWORK_NODE_IDS);
                                JsonArray partnerNodeIdsInObject = (JsonArray) objectFromStore
                                        .getJsonObject(DATA_NODE)
                                        .getValue(PARTNER_NETWORK_NODE_IDS);
                                if ((partnerNodeIdsInRequest == null
                                        && partnerNodeIdsInObject != null)
                                        || (partnerNodeIdsInRequest != null
                                        && partnerNodeIdsInObject != null
                                        && !partnerNodeIdsInRequest
                                        .getList()
                                        .containsAll(partnerNodeIdsInObject.getList()))) {
                                    return Single.error(new BadRequestException(
                                            "Values in the field "
                                                    + PARTNER_NETWORK_NODE_IDS
                                                    + " once set cannot be removed in a subsequent request"));
                                }
                                // throw an exception if the request has a different PROCESS_NETWORK_ID
                                String processNetworkIdInRequest = jsonObject
                                        .getString(PROCESS_NETWORK_ID);
                                String processNetworkIdInObject = objectFromStore
                                        .getString(PROCESS_NETWORK_ID);
                                if ((processNetworkIdInRequest == null
                                        && processNetworkIdInObject != null)
                                        || (StringUtils.isNotEmpty(processNetworkIdInRequest)
                                        && StringUtils.isNotEmpty(processNetworkIdInObject)
                                        && !processNetworkIdInRequest.equals(processNetworkIdInObject))) {
                                    return Single.error(new BadRequestException(PROCESS_NETWORK_ID
                                            + " is immutable field and the value of this field has been set"
                                            + " and cannot be updated"));
                                }
                            } else {
                                action = FactGenerator.Action.CREATE;
                            }
                            // check if delta calculation is needed
                            if (isDeltaCalculationNeeded) {
                                // process the pipeline request -> perform business rule validation
                                // and fact generation
                                S3PresignedToGetRequest presignedUrlGetRequest = S3PresignedToGetRequest
                                        .builder()
                                        .withKeyRelative(keyRelative)
                                        .withS3Type(s3TypeEnum)
                                        .withSignatureValidityInMins(5)
                                        .build();
                                S3Options options = S3Options.builder().build();
                                return getPreviousObjectUrl(keyRelative, s3TypeEnum, update).flatMap(prevUrl -> {
                                    return processPipelineRequest(fullKey, jsonObject, action,
                                            customization.get(), rotSchemaInfo.get(), pipelineRequestContext.get())
                                            .flatMap(contextPack ->
                                                    putModeledObjectWithAttachments(dnpContextRx.worldview().s3(),
                                                            s3TypeEnum, keyRelative,
                                                            bytes,
                                                            "application/octet-stream",
                                                            metadataToS3,
                                                            update, schemaId, subType, jsonObject, s3ETag,
                                                            customization.get() != null
                                                                    && customization.get().isPrimaryObjectType())
                                                            .flatMap(response -> {
                                                                String versionId = response.versionId();
                                                                contextLogger.debug("Version: {}", versionId);
                                                                String prevObjUrl;
                                                                //checking versionId for identifying if it's a versioned
                                                                // bucket and prevUrl length to check if it is
                                                                // an update or put request
                                                                if (versionId != null && prevUrl.length() > 0) {
                                                                    prevObjUrl = prevUrl;
                                                                } else {
                                                                    prevObjUrl = null;
                                                                }
                                                                return generatePresignedUrl(presignedUrlGetRequest)
                                                                    .flatMap(url -> {
                                                                        var factMessage = contextPack
                                                                                .getPipelineRequestContextList()
                                                                                .stream()
                                                                                .findFirst()
                                                                                .map(PipelineRequestContext
                                                                                        ::getDataMeshFactMessage)
                                                                                .orElse(null);

                                                                        if (!isFactGenerationDisabled()
                                                                                && factMessage != null) {
                                                                            var isLargeObject = contextPack
                                                                                    .getPipelineRequestContextList()
                                                                                    .stream()
                                                                                    .findFirst()
                                                                                    .map(PipelineRequestContext
                                                                                            ::getIsLargeObject)
                                                                                    .orElse(false);
                                                                            contextLogger.debug("S3ClientRxImpl"
                                                                                            + "::isLargeObject:{}",
                                                                                                isLargeObject);
                                                                            if (isLargeObject) {
                                                                                var factData = factMessage
                                                                                            .getData();
                                                                                factData.setObjectPresignedUrl(url);
                                                                                factData.setUpdatedObject(null);
                                                                                factData.setPreviousobjectPresignedUrl(
                                                                                                    prevObjUrl);
                                                                                factMessage.setData(factData);
                                                                            }
                                                                            contextLogger.debug("S3ClientRxImpl"
                                                                                                + "::FactData: {}",
                                                                                    factMessage.getData().toString());
                                                                            return publishFactMessageRx(factMessage)
                                                                                        .retry(3)
                                                                                        .onErrorResumeNext(e
                                                                                                ->
                                                                                                factMsgExceptionWrapper(
                                                                                                        e))
                                                                                        .andThen(Single.just(response));
                                                                        }
                                                                        return Single.just(response);
                                                                    });
                                                            }));
                                });
                            } else {
                                return putModeledObjectWithAttachments(dnpContextRx.worldview().s3(),
                                        s3TypeEnum, keyRelative, bytes,
                                        "application/octet-stream",
                                        metadataToS3, update, schemaId, subType, jsonObject, s3ETag,
                                        customization.get() != null
                                                && customization.get().isPrimaryObjectType())
                                        .doOnSuccess(response ->
                                                contextLogger.debug("VersionId: {}", response.versionId()));
                            }
                        });

        if (cacheAdapter.getGlobalCacheEnabled() && cacheAdapter.getWvCacheConfig().isEnableS3DataCache()) {
            //To handle the race condition
            //1. Acquire a lock in cache
            //2. Perform put operation in s3
            //3. Invalidate (delete) the cache locked entry (release lock)
            String cacheKey = getCacheKey(s3TypeEnum, keyRelative, LATEST_VERSION_GUID);
            int expiryTime = cacheAdapter.getWvCacheConfig().getCacheWriteLockExpiryTimeS3();
            return lockCacheKey(cacheKey, expiryTime)
                    .flatMap(result -> {
                        Throwable throwable = result.getThrowable();
                        if (Objects.nonNull(throwable)) {
                            contextLogger.error("Failed to lockCacheKey. cacheKey : {}. Failing the API.",
                                    cacheKey);
                            return Single.error(cacheLockException(cacheKey, throwable));
                        }
                        if (update) {
                            //This check is to ensure that only perform update operation
                            // if object exists in s3
                            return doesObjectExistInternal(s3TypeEnum, keyRelative)
                                    .flatMap(isObjectExist -> {
                                        if (!isObjectExist) {
                                            contextLogger.debug("Additional Check for "
                                                    + "doesObjectExistInternal false");
                                            invalidateCacheKey(cacheKey).subscribeOn(Schedulers.io())
                                                    .subscribe();
                                            return Single.error(new Exception("NoSuchKeyException"));
                                        }
                                        return putObjectResponseSingle
                                                .doOnEvent((out, err) ->
                                                        invalidateCacheKey(cacheKey)
                                                                .subscribeOn(Schedulers.io())
                                                                .subscribe());
                                    });
                        } else {
                            return putObjectResponseSingle
                                    .doOnEvent((out, err) -> invalidateCacheKey(cacheKey)
                                            .subscribeOn(Schedulers.io())
                                            .subscribe());
                        }
                    });
        } else {
            contextLogger.debug("Cache is disabled");
            return putObjectResponseSingle;
        }
    }

    protected Single<String> getPreviousObjectUrl(String keyRelative, S3TypeEnum s3TypeEnum, Boolean update) {
        if (update) {
            return headObject(s3TypeEnum, keyRelative, null)
                    .map(response -> response.getValueForField("VersionId", String.class)
                            .orElse("non-versioned"))
                    .flatMapSingle(versionId -> {
                        if (versionId.equals("non-versioned")) {
                            contextLogger
                                    .info("versionId is null,skipping, keyRelative: {}, s3TypeEnum: {}",
                                            keyRelative, s3TypeEnum);
                            return Single.just("");
                        }
                        S3PresignedToGetRequest request = S3PresignedToGetRequest
                                .builder()
                                .withKeyRelative(keyRelative)
                                .withS3Type(s3TypeEnum)
                                .withSignatureValidityInMins(5)
                                .withVersionId(versionId)
                                .build();
                        //fetch presignedUrl
                        return generatePresignedUrl(request);
                    });
        } else {
            return  Single.just("");
        }
    }

    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum      s3TypeEnum
     * @param keyRelative     keyRelative
     * @param bytes           payload
     * @param contentEncoding contentEncoding
     * @param metadata        metadata
     * @param update          is an update operation
     * @return {@code Single<PutObjectResponse>}
     */
    protected Single<PutObjectResponse> putModeledObjectWithAttachments(
            S3ClientRx s3ClientRx,
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            String contentEncoding,
            Map<String, String> metadata,
            Boolean update,
            String schemaId,
            String subType,
            JsonObject jsonObject,
            String s3ETag,
            boolean isPrimaryObjectType) throws Exception {

        Boolean isDocument = jsonObject.getJsonObject("data").containsKey("documentDetails");
        AtomicReference<List<Pair<String, RftFileAttachment>>> attachmentsFieldsList =
                new AtomicReference<>(new ArrayList<>());
        return TLRedisClientRegistry.getProvider().getClient()
                .flatMap(tlRedisClient -> {
                    ROTProperties rotProperties = null;
                    List<Pair<String, RftFileAttachment>> collectedAttachments = new ArrayList<>();

                    if (isPrimaryObjectType) {
                        rotProperties = SchemaUtils
                                .getROTProperties(getSolutionId(),
                                        tlRedisClient,
                                        contextLogger, subType, tlrotSchemaInfoCache, schemaId);
                    }

                    if (isDocument) {
                        String absoluteField = "/data/documentDetails/document";
                        String document = jsonObject.getJsonObject("data")
                                .getJsonObject("documentDetails")
                                .getString("document");

                        try {
                            JsonNode jsonNode = OBJECT_MAPPER.readTree(document);
                            RftVersionedFileAttachment extendedAttachment = OBJECT_MAPPER.convertValue(jsonNode,
                                    RftVersionedFileAttachment.class);

                            if (extendedAttachment != null) {
                                contextLogger.debug("collectAttachmentsFromJsonObject at path: {}", absoluteField);
                                collectedAttachments.add(Pair.of(absoluteField, extendedAttachment));
                            }
                        } catch (Exception ex) {
                            contextLogger.debug("Ignore field when trying to convert to RFTFileAttachmentExtended: {}",
                                    absoluteField, ex);
                        }
                    }

                    if (rotProperties != null && !rotProperties.getAttachmentFields().isEmpty()) {
                        collectedAttachments.addAll(collectFileAttachmentFields(jsonObject,
                                rotProperties.getAttachmentFields(), contextLogger));
                    }

                    attachmentsFieldsList.set(collectedAttachments);

                    contextLogger.info("putModeledObjectWithAttachments: attachmentsFieldsList: {}",
                            attachmentsFieldsList.get());

                    return Single.just(collectedAttachments);
                })
                .flatMap(collectedAttachments -> {
                    // Validate attachments
                    return Observable.fromIterable(collectedAttachments)
                            .flatMapSingle(attachment -> {
                                // Check filename validation
                                String filename = attachment.getRight().getFileName();
                                String s3FileReference = attachment.getRight().getS3FileReference();
                                contextLogger.debug("Filename: {}",filename);
                                if (filename != null && (filename.contains("/") || filename.contains(";"))) {
                                    return Single.error(new BadRequestException(
                                            "Invalid characters in filename. '/' and ';' are not allowed: "
                                                    + filename));
                                }

                                //check fileExtension
                                String fileExtension = attachment.getRight().getFileExtension();
                                if (BLACKLISTED_EXTENSIONS.contains(fileExtension)) {
                                    contextLogger.debug("Filename: {}, Extension: {}",
                                            filename, fileExtension);
                                    return Single.error(new BadRequestException(
                                            "The file attachment has blacklisted extension: "
                                                    + s3FileReference));
                                }

                                //Check extension in fileName
                                int lastDotIndex = -1;
                                String  extensionInFileName = "";

                                if (filename != null) {
                                    lastDotIndex = filename.lastIndexOf('.');
                                }

                                if (lastDotIndex > 0 && lastDotIndex < filename.length() - 1) {
                                    extensionInFileName = filename.substring(lastDotIndex + 1);
                                    if (BLACKLISTED_EXTENSIONS.contains(extensionInFileName)) {
                                        contextLogger.debug("Filename: {}, Extension: {}",
                                                filename, extensionInFileName);
                                        return Single.error(new BadRequestException(
                                                "The file attachment has blacklisted extension: "
                                                        + s3FileReference));
                                    }
                                }

                                // Check s3fileReference extension
                                String s3RefExtension = "";
                                lastDotIndex = s3FileReference.lastIndexOf('.');
                                if (lastDotIndex > 0 && lastDotIndex < s3FileReference.length() - 1) {
                                    s3RefExtension = s3FileReference.substring(lastDotIndex + 1);
                                    if (BLACKLISTED_EXTENSIONS.contains(s3RefExtension)) {
                                        contextLogger.debug("s3FileReference: {}, Extension: {}",
                                                s3FileReference, s3RefExtension);
                                        return Single.error(new BadRequestException(
                                                "The file attachment referenced has blacklisted extension: "
                                                        + s3FileReference));
                                    }
                                }

                                // Check MIME type validation
                                return getMimeTypeAndCheckBlacklist(attachment.getRight(), s3TypeEnum)
                                        .flatMap(isMimeBlacklisted -> {
                                            if (isMimeBlacklisted) {
                                                contextLogger.debug("S3FileReference: {}, isMimeBlacklisted:{}",
                                                        attachment.getRight().getS3FileReference(),isMimeBlacklisted);
                                                return Single.error(new BadRequestException(
                                                        "The file attachment referenced has blacklisted MIME Type :"
                                                                + attachment.getRight().getS3FileReference()));
                                            }
                                            return Single.just(attachment);
                                        });
                            })
                            .ignoreElements()
                            .andThen(Single.just(collectedAttachments));
                })
                .flatMap(validatedAttachments ->
                        proceedWithTaggingAndPutObject(jsonObject, validatedAttachments, s3TypeEnum,
                                keyRelative, contentEncoding, metadata, update, s3ETag));
    }

    private Single<Boolean> isMimeTypeBlacklisted(String mimeType) {
        if (mimeType == null) {
            return Single.just(false);
        }
        return Single.fromCallable(() -> {
            return BLACKLISTED_FILE_TYPES.stream()
                    .anyMatch(mimeType::contains);
        });
    }

    private Single<Boolean> getMimeTypeAndCheckBlacklist(RftFileAttachment rftFileAttachment, S3TypeEnum s3TypeEnum) {
        // Extract S3 information from the attachment
        String s3Key = rftFileAttachment.getS3FileReference();
        return dnpContextRx.worldview().s3()
                .getUnmodeledObjectAsBytes(s3TypeEnum,s3Key)
                .flatMapSingle(bytes -> TikaProcessor.getInstance().getMimeType(bytes))
                .flatMap(mimeType -> {
                    contextLogger.debug("Detected MIME type: {} for S3 key: {}", mimeType, s3Key);
                    return isMimeTypeBlacklisted(mimeType);
                })
                .onErrorReturn(throwable -> {
                    contextLogger.warn("Failed to get MIME type for {}: {}", s3Key, throwable.getMessage());
                    // If we can't determine MIME type, assume it's not blacklisted to be safe
                    return false;
                });
    }

    /**
     * Generate a pre-signed URL for get or put object
     *
     * @param request An S3PresignedRequest object containing all the required fields. This is an abstract request and
     *                it's current implementations are {@code S3PresignedToGetRequest} and {@code
     *                S3PresignedToPutRequest}
     *                to support generating pre-signed URLs to GET and PUT objects respectively.
     *                Need to be built using it's respective request builders.
     *                Server side encryption will be enabled on pre-signed URL to PUT objects.
     *                "x-amz-server-side-encryption: AES256" header will need to be set when uploading objects using
     *                the pre-signed url.
     * @return pre-signed URL
     */
    public Single<String> generatePresignedUrl(S3PresignedRequest request) {
        Single<String> action;

        if (request instanceof S3PresignedToGetRequest) {
            action = doesObjectExistInternal(request.getS3Type(), request.getKeyRelative(), request.getVersionId())
                    .filter(exists -> exists)
                    .switchIfEmpty(Single.error(keyRelativeNotFoundException(request.getKeyRelative())))
                    .flatMap(exists -> hasAccess(request.getS3Type(), request.getKeyRelative()))
                    .filter(access -> access)
                    .switchIfEmpty(Single.error(
                            accessDeniedException("User does not have access to the object "
                                    + "to create GET presigned URL")))
                    .flatMap(access -> presignedUrlToGetInternal((S3PresignedToGetRequest) request))
                    .onErrorResumeNext(ex -> handleExceptionSingle(ex, request.getS3Type(), request
                                    .getKeyRelative(),
                            request.getVersionId()));
        } else if (request instanceof S3PresignedToPutRequest) {
            action = authorizeByS3ClientOwner(request.getKeyRelative())
                    .andThen(presignedUrlToPutInternal((S3PresignedToPutRequest) request, false));
        } else {
            action = Single.error(new BadRequestException("Invalid S3PresignedRequest"));
        }

        return wrapInMetricsSingle(action, S3MetricsEnum.GENERATE_PRESIGNED_URL);
    }

    /**
     * Throws throwable when failed to publish fact message
     * @param throwable throwable
     * @return Completable
     */
    public Completable factMsgExceptionWrapper(Throwable throwable) {
        String exMessage = "Failed to publish fact message and hence failing the transaction";
        return Completable
                .fromSingle(Single.error(failedToSendFactMessageException(exMessage, throwable)));
    }

    /**
     * Perform a HEAD action on an object.
     *
     * @param s3TypeEnum        S3 bucket type
     * @param keyRelative message specific suffix string to be appended to keyPrefix
     * @param s3Options   The {@link S3Options} object built using the {@link S3Options.Builder}
     *                    containing optional information
     * @return A Maybe {@link HeadObjectResponse} representing the result of head action
     */
    public Maybe<HeadObjectResponse> headObject(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked headObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        String versionId = getVersionId(s3TypeEnum, s3Options);

        Maybe<HeadObjectResponse> action = headObjectInternal(s3TypeEnum, keyRelative, versionId)
                .map(headObjectResponse -> {
                    // remove the "schema-" prefix from the metadata keys and convert them to camel case
                    HeadObjectResponse.Builder builder = headObjectResponse.toBuilder();
                    Map<String, String> metadataFromS3 = headObjectResponse.metadata();
                    Map<String, String> metadata = removeSchemaPrefixFromMetadata(metadataFromS3);
                    metadata = S3Utils.convertMetadataKeysToCamelCase(metadata);
                    metadata = removeAccessControlsFieldsFromMetadata(metadata);
                    return builder.metadata(metadata).build();
                })
                .onErrorResumeNext(ex -> {
                    contextLogger.debug(String.format("Error when calling headObject for key relative %s",
                            keyRelative), ex);
                    if (ex instanceof NoSuchKeyException || (ex.getMessage() != null
                            && (ex.getMessage().contains("NoSuchKeyException")
                            || ex.getMessage().contains("The specified version does not exist")
                            || ex.getMessage().contains("Invalid version id specified")
                            || ex.getMessage().contains("null")))
                    ) {
                        return Maybe.empty();
                    } else {
                        return Maybe.error(ex);
                    }
                });
        return wrapInMetricsMaybe(action, S3MetricsEnum.HEAD_OBJECT);
    }

    private Single<PutObjectResponse> proceedWithTaggingAndPutObject(JsonObject jsonObject, List<Pair<String,
                                                                             RftFileAttachment>> attachments,
                                                                     S3TypeEnum s3TypeEnum,
                                                                     String keyRelative, String contentEncoding,
                                                                     Map<String, String> metadata,
                                                                     Boolean update,
                                                                     String s3ETag) throws Exception {

        contextLogger.debug(() -> "attachmentsFieldsList: " + attachments.stream()
                .map(Pair::getLeft)
                .collect(Collectors.joining(", ")));

        return Gen2WVFileOperationsUtils
                .updateTags(jsonObject, ((WorldviewClientRxImpl) dnpContextRx.worldview()).getRawS3Client(),
                        attachments, contextLogger)
                .flatMap(taggingResult ->
                        putObjectInternal(s3TypeEnum, keyRelative,
                                jsonObject.toBytes().get(), contentEncoding, metadata, update, s3ETag)
                                .doOnError(err -> dnpContextRx.log().error("Something went "
                                        + "wrong while persisting object to S3", err)))
                .onErrorResumeNext(err -> {
                    if (!(err instanceof IllegalStateException
                            && err.getMessage().contains("The file attachment does not exist in S3:"))) {
                        return rollBackTags(((WorldviewClientRxImpl) dnpContextRx.worldview())
                                .getRawS3Client(), attachments, contextLogger)
                                .flatMap(rollbackResponse -> Single.error(err));
                    }
                    return Single.error(err);
                });
    }

    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum      s3TypeEnum
     * @param keyRelative     keyRelative
     * @param bytes           payload
     * @param contentEncoding contentEncoding
     * @param metadata        metadata
     * @param update          is an update operation
     * @return {@code Single<PutObjectResponse>}
     */
    protected Single<PutObjectResponse> putObjectInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            String contentEncoding,
            Map<String, String> metadata,
            Boolean update,
            String s3ETag) {

        // prepare the request
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(bucket)
                .key(fullKey)
                .contentLength((long) bytes.length)
                .contentEncoding(contentEncoding)
                .metadata(metadata);

        boolean s3ETagCheckToBePerformed = update && s3ETag != null && !s3ETag.isEmpty();
        if (s3ETagCheckToBePerformed) {
            contextLogger.debug("putObjectInternal adding eTag check for update S3 request. keyRelative: {}, "
                    + "s3ETag: {}", keyRelative, s3ETag);
            builderRequest.overrideConfiguration(o -> o.putHeader("If-Match", s3ETag));
        }

        // handle server side encryption
        String bucketType = StringUtils.substringAfterLast(bucket, "-");
        if (bucketMap.get(bucketType).getServerSideEncryption()) {
            builderRequest.serverSideEncryption(ServerSideEncryption.AES256);
        }

        // build and execute the request
        PutObjectRequest request = builderRequest.build();
        RequestBody body = RequestBody.fromBytes(bytes);

        CompletableFuture<PutObjectResponse> response =
                s3AsyncClient.putObject(request, AsyncRequestBody.fromBytes(bytes));
        return ScheduledRxUtils.singleFromFuture(response)
                .onErrorResumeNext(throwable -> {
                    if (s3ETagCheckToBePerformed
                            && throwable.getCause() instanceof S3Exception) {
                        S3Exception s3Ex = (S3Exception) throwable.getCause();
                        if (s3Ex.statusCode() == 412) {
                            String message = String.format("OptimisticLockingException: The provided "
                                    + "eTag [%s] does not "
                                    + "match the current version of the object. Please retry with the "
                                    + "correct or updated eTag. [key: %s]", s3ETag, keyRelative);
                            return Single.error(new OptimisticLockingException(message, s3Ex));
                        }
                    }
                    return Single.error(throwable);
                });
    }

    /**
     * Gets the modeled JSON object stored in Amazon S3 under the specified bucket and key.
     *
     * @param s3TypeEnum        S3 bucket type
     * @param keyRelative message specific suffix string to be appended to keyPrefix
     * @param s3Options   The {@link S3Options} object built using the {@link S3Options.Builder}
     *                    containing optional information
     * @return A Maybe {@link JsonObject} representing the desired JSON object
     *      stored in S3 along with its metadata as JsonObject
     */
    public Maybe<JsonObject> getModeledObject(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.debug("Invoked getObject on S3ClientRx, s3TypeEnum:{}, keyRelative:{}",
                s3TypeEnum, keyRelative);

        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Maybe.error(emptyKeyRelativeException());
        }

        String versionId = isVersioningSupported(s3TypeEnum) && Objects.nonNull(s3Options)
                && s3Options.getVersionId() != null
                ? s3Options.getVersionId()
                : LATEST_VERSION_GUID;

        var action = Maybe.<JsonObject>empty();
        if (cacheAdapter.getGlobalCacheEnabled() && cacheAdapter.getWvCacheConfig().isEnableS3DataCache()) {
            action = cacheAdapter.getWithLoader(getCacheKey(s3TypeEnum, keyRelative, versionId),
                    createDataLoader(),
                    contextLogger,
                    dnpHeaderData,
                    isLinkingOn,
                    linkingOffObjectTypes,
                    false,
                    tokenClient
            ).onErrorResumeNext(throwable -> {
                // if memcached server error belongs to any of the following, fetch object from S3 as fallback strategy
                List<CacheException.Code> errCodes = List.of(
                        CacheException.Code.SERVER_UNREACHABLE,
                        CacheException.Code.SERVER_BUSY,
                        CacheException.Code.SERVER_OTHERS,
                        CacheException.Code.UNKNOWN);
                if (throwable instanceof CacheException && errCodes.contains(((CacheException) throwable).getCode())) {
                    s3FileToBeCheckedOnOldPath.remove(keyRelative);
                    return getModeledObjectWithFullKeyWithVersion(getCacheKey(s3TypeEnum, keyRelative, versionId));
                } else {
                    return Maybe.error(throwable);
                }
            });
        } else {
            action = getModeledObjectWithFullKeyWithVersion(getCacheKey(s3TypeEnum, keyRelative, versionId));
        }

        return wrapInMetricsMaybe(action, S3MetricsEnum.GET_MODELED_OBJECT);
    }

    private S3ObjectLoader createDataLoader() {
        return new S3ObjectLoader(cacheAdapter.getWvCacheConfig()) {
            @Override
            public Single<LoadedData> load(Set<String> keys) {
                contextLogger.debug("DataLoader: getting {} records from db", keys.size());
                return Single.fromCallable(() -> keys.iterator().next())
                        .flatMapMaybe(key -> getModeledObjectWithFullKeyWithVersion(key)
                                .defaultIfEmpty(new JsonObject())
                                .map(s3Object -> {
                                    if (s3Object.isEmpty()) {
                                        return new LoadedData(Collections.emptyMap(), Collections.emptyMap());
                                    } else {
                                        String schemaId = s3Object.getString(SCHEMA_ID);
                                        return new LoadedData(Map.of(key, s3Object.toString()), Map.of(key, schemaId));
                                    }
                                }))
                        .toSingle();
            }
        };
    }

    private Maybe<JsonObject> getModeledObjectWithFullKeyWithVersion(String fullKeyWithVersion) {
        var s3PathComponents = getS3ObjectPathComponents(fullKeyWithVersion);
        var s3TypeEnum = s3PathComponents.getLeft();
        var keyRelative = s3PathComponents.getMiddle();
        var versionId = LATEST_VERSION_GUID.equals(s3PathComponents.getRight()) ? null : s3PathComponents.getRight();

        return getObjectMetadataInternal(s3TypeEnum, keyRelative, versionId)
                .filter(metadata -> hasAccess(keyRelative, true, metadata))
                .switchIfEmpty(Maybe.empty())
                .flatMap(metadata -> getModeledObjectInternal(
                        s3TypeEnum, keyRelative, versionId).toMaybe())
                .onErrorResumeNext(ex -> {
                    return handleExceptionMaybe(ex, s3TypeEnum, keyRelative);
                });
    }

    /**
     * Returns (and initializes if needed) the HTTP Client used in this class
     */
    HttpClient getHttpClient() {
        if (httpClient == null) {
            synchronized (this) {
                if (httpClient == null) {
                    contextLogger.info("BaseS3Client: Creating new httpClient");
                    httpClient = HttpClient.newBuilder().build();
                }
            }
        }
        contextLogger.debug("BaseS3Client: Returning existing httpClient");
        return httpClient;
    }
}
