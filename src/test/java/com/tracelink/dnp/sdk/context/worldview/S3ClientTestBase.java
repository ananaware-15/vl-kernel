package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.rx.WvCacheConfig;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricsEnum;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.client.exception.WvClientException;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.JsonObject;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Triple;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.containers.localstack.LocalStackContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.Delete;
import software.amazon.awssdk.services.s3.model.ObjectIdentifier;

import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.S3;

/**
 * Base class for s3Client unit test classes.
 * Sets up the LocalStack (stand-in for AWS s3) and the 2 AWS s3 clients that get
 * used by s3ClientImpl and s3ClientRxImpl.
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*",
        "javax.management.*", "javax.net.ssl.*", "javax.crypto.*"})
@PrepareForTest({Schedulers.class})
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientTestBase {

    static DockerImageName localstackImage = DockerImageName.parse("localstack/localstack:0.12.0");
    // comment the below if running localstack container locally to run unit tests locally
    @ClassRule
    public static LocalStackContainer localstack = new LocalStackContainer(localstackImage)
            .withServices(S3);

    private static URI awsEndpointOverride;
    private static String awsRegion;
    private static String accessKey;
    private static String secretKey;

    // uncomment the below if running localstack container locally
    // By default it runs on port 4566. If not, update the port accordingly.
//    private static URI awsEndpointOverride = URI.create("http://localhost:4566");
//    private static String awsRegion = "us-east-1";
//    private static String accessKey = "test";
//    private static String secretKey = "test";

    public static final String APP_NAME = "app-name";
    public static final String DATASPACE = "dataspace";
    public static final String LICENSE_PLATE = "licensePlate";
    public static final String LOCALIZATION_CODE = "localizationCode";
    public static final String OWNER_ID = "ownerId";
    public static final String AUTHZ_TOKEN = "authzToken";
    public static final String PUBLISHER = "publisher";
    public static final String EVENT_ID = "eventId";
    public static final String PAYLOAD_URI = "payloadUri";
    public static final long TIMESTAMP = 1000l;
    public static final String EVENT_NAME = "eventName";
    public static final String CORRELATION_ID = "correlationId";
    public static final String FROM_METHOD = "fromMethod";
    public static final boolean IS_MOCK = true;
    public static final String CREATED_BY_USER_ID = "createdByUserId";
    public static final String LAST_UPDATED_BY_USER_ID = "lastUpdatedByUserId";
    public static final String CREATION_DATE_TIME = "creationDateTime";
    public static final String LAST_UPDATED_DATE_TIME = "lastUpdatedDateTime";

    public static Vertx vertx = Vertx.vertx();

    // these are used by each s3 client
    public static ModuleContext moduleContext;
    public static ContextLogger contextLogger;
    public static AwsClientConfiguration awsClientConfiguration;

    public static S3ClientRxCacheAdapter cacheAdapterMock;
    public static WvCacheConfig wvCacheConfigMock;

    public static WorldviewMetricRegistry worldviewMetricRegistryMock;

    // bucket names
    public static List<String> allBuckets = List.of(
            "devkubvir-devtest03-dnp-dynamic",
            "devkubvir-devtest03-dnp-ephemeral",
            "devkubvir-devtest03-dnp-archive",
            "devkubvir-devtest03-dnp-static",
            "devkubvir-devtest03-dnp-transfer",
            "devkubvir-devtest03-dnp-quarantine"
    );

    public static List<String> bucketsWithVersioning = List.of(
            "devkubvir-devtest03-dnp-static"
    );

    //AWS s3 clients
    @Mock
    protected static S3Client awsS3Client; //synchronous s3Client is used by s3ClientRxImpl in few cases
    @Mock
    protected static S3AsyncClient awsAsyncS3Client;

    // metrics
    private static Map<String, Counter> counters;
    private static Map<String, Timer> timers;
    private static Map<String, Double> counterValue;
    private static Map<String, Long> timerValue;

    @Before
    public void beforeEach() throws Exception {
        TestUtils.setupThreading();
    }

    @BeforeClass
    public static void before() throws WvClientException {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", S3ClientTestBase.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        awsEndpointOverride = localstack.getEndpointOverride(S3);
        awsRegion = localstack.getRegion();
        accessKey = localstack.getAccessKey();
        secretKey = localstack.getSecretKey();

        AwsCredentialsProvider awsCredsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(
                accessKey, secretKey
        ));

        cacheAdapterMock = Mockito.mock(S3ClientRxCacheAdapter.class);
        wvCacheConfigMock = Mockito.mock(WvCacheConfig.class);
        Mockito.when(cacheAdapterMock.getGlobalCacheEnabled()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getWvCacheConfig()).thenReturn(wvCacheConfigMock);
        Mockito.when(wvCacheConfigMock.isEnableS3DataCache()).thenReturn(false);
        Mockito.when(cacheAdapterMock.getCacheInvalidator()).thenReturn(NoOpCacheInvalidator.newInstance(contextLogger));

        //create an asynchronous AWS S3 Client that talks to LocalStack instance
        awsAsyncS3Client = S3AsyncClient
                .builder()
                .endpointOverride(awsEndpointOverride)
                .credentialsProvider(awsCredsProvider)
                .region(Region.of(awsRegion))
                .build();

        //create a synchronous AWS s3 client that talks to localstack
        awsS3Client = S3Client
                .builder()
                .endpointOverride(awsEndpointOverride)
                .credentialsProvider(awsCredsProvider)
                .region(Region.of(awsRegion))
                .build();

        //in the LocalStack instance, clear and delete all previously created buckets if any
        deleteAllBuckets();

        //in the LocalStack instance create the bucket for these tests
        createAllBuckets(awsS3Client);

        //load the s3 config
        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        JsonObject moduleContextConfig = new JsonObject();
        moduleContextConfig.put("aws", s3config);

        //create the module context
        moduleContext = ModuleContext.builder(moduleContextConfig).build();
        //create ContextLogger
        contextLogger = Utils.createStartUpLogger(S3ClientImplTest.class, moduleContext);
        //create the AwsClientConfiguration
        awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);

        // init metric registry
        initWorldviewMetricRegistryMock();

        TestUtils.setupThreading();
    }

    @Rule
    public TestName testName = new TestName();

    /**
     * returns the name of the currently executing test method
     *
     * @return
     */
    public String getTestName() {
        return testName.getMethodName();
    }

    public static void initWorldviewMetricRegistryMock() throws WvClientException {

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        counters = new HashMap<>();
        timers = new HashMap<>();
        counterValue = new HashMap<>();
        timerValue = new HashMap<>();

        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        worldviewMetricRegistryMock = PowerMockito.spy(new WorldviewMetricRegistry(S3ClientTestBase.class, moduleContext));

        // mock counters
        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getCounter(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_SUCCESS_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getSuccessCounter(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_COUNTER";
            return counters.computeIfAbsent(metricName, key -> mockCounter(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getFailureCounter(any(WorldviewMetricsEnum.class));

        // mock timers
        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getTimer(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_SUCCESS_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getSuccessTimer(any(WorldviewMetricsEnum.class));

        PowerMockito.doAnswer(inv -> {
            WorldviewMetricsEnum metricsEnum = inv.getArgument(0);
            String metricName = metricsEnum + "_FAIL_TIMER";
            return timers.computeIfAbsent(metricName, key -> mockTimer(metricRegistry, metricName));
        }).when(worldviewMetricRegistryMock).getFailureTimer(any(WorldviewMetricsEnum.class));
    }

    public static Counter mockCounter(DefaultMetricRegistry metricRegistry, String metricName) {
        Counter counter = PowerMockito.spy(metricRegistry.counter(S3ClientTestBase.class, metricName));
        PowerMockito.doAnswer(inv1 -> {
            double val = inv1.getArgument(0);
            return counterValue.compute(metricName, (key1, value) -> {
                if (value == null) {
                    value = 0D;
                }
                return value + val;
            });
        }).when(counter).increment(anyDouble());
        PowerMockito.doAnswer(inv1 -> {
            double val = counterValue.getOrDefault(metricName, 0.0);
            return val;
        }).when(counter).count();
        return counter;
    }

    public static Timer mockTimer(DefaultMetricRegistry metricRegistry, String metricName) {
        Timer timer = PowerMockito.spy(metricRegistry.timer(S3ClientTestBase.class, metricName));
        PowerMockito.doAnswer(inv1 -> {
            long duration = inv1.getArgument(0);
            return timerValue.compute(metricName, (key1, value) -> {
                if (value == null) {
                    value = 0L;
                }
                return value + duration;
            });
        }).when(timer).record(anyLong(), any(TimeUnit.class));
        PowerMockito.doAnswer(inv1 -> timerValue.getOrDefault(metricName, 0L)).when(timer).count();
        return timer;
    }

    public static Triple<Double, Double, Double> getCounterValues(WorldviewMetricsEnum metricsEnum) throws WvClientException {
        double val = worldviewMetricRegistryMock.getCounter(metricsEnum).count();
        double successVal = worldviewMetricRegistryMock.getSuccessCounter(metricsEnum).count();
        double failureVal = worldviewMetricRegistryMock.getFailureCounter(metricsEnum).count();
        return Triple.of(val, successVal, failureVal);
    }

    public static Triple<Long, Long, Long> getTimerValues(WorldviewMetricsEnum metricsEnum) throws WvClientException {
        long val = worldviewMetricRegistryMock.getTimer(metricsEnum).count();
        long successVal = worldviewMetricRegistryMock.getSuccessTimer(metricsEnum).count();
        long failureVal = worldviewMetricRegistryMock.getFailureTimer(metricsEnum).count();
        return Triple.of(val, successVal, failureVal);
    }

    public static void verifyMetrics(
            WorldviewMetricsEnum metricsEnum, Triple<Double, Double, Double> previousCounterValues,
            Triple<Long, Long, Long> previousTimerValues, double successCount, double errorCount) throws WvClientException {

        Triple<Double, Double, Double> currentCounterValues = getCounterValues(metricsEnum);
        Triple<Long, Long, Long> currentTimerValues = getTimerValues(metricsEnum);

        double previousCounterValue = previousCounterValues.getLeft();
        double previousSuccessCounterValue = previousCounterValues.getMiddle();
        double previousFailureCounterValue = previousCounterValues.getRight();

        double currentCounterValue = currentCounterValues.getLeft();
        double currentSuccessCounterValue = currentCounterValues.getMiddle();
        double currentFailureCounterValue = currentCounterValues.getRight();

        long previousTimerValue = previousTimerValues.getLeft();
        long previousSuccessTimerValue = previousTimerValues.getMiddle();
        long previousFailureTimerValue = previousTimerValues.getRight();

        long currentTimerValue = currentTimerValues.getLeft();
        long currentSuccessTimerValue = currentTimerValues.getMiddle();
        long currentFailureTimerValue = currentTimerValues.getRight();

        assertEquals(String.format("%s: expected:%f, actual:%f", metricsEnum, successCount + errorCount, currentCounterValue - previousCounterValue),
                successCount + errorCount, currentCounterValue - previousCounterValue, 0D);
        assertTrue(currentTimerValue > previousTimerValue);

        if (successCount > 0) {
            assertEquals(String.format("%s: expected:%f, actual:%f", metricsEnum + "_SUCCESS", successCount, currentSuccessCounterValue - previousSuccessCounterValue),
                    successCount, currentSuccessCounterValue - previousSuccessCounterValue, 0D);
            assertTrue(currentSuccessTimerValue > previousSuccessTimerValue);
        }

        if (errorCount > 0) {
            assertEquals(String.format("%s: expected:%f, actual:%f", metricsEnum + "_FAIL", errorCount, currentFailureCounterValue - previousFailureCounterValue),
                    errorCount, currentFailureCounterValue - previousFailureCounterValue, 0D);
            assertTrue(currentFailureTimerValue > previousFailureTimerValue);
        }
    }

    // util method to compare two modeled objects
    // S3Client internally adds few metadata during PUT or UPDATE if those needs to be skipped while compare, set skipS3ClientAddedMetadata to true
    public static boolean compareModeledObjects(com.tracelink.dnp.utils.parser.JsonObject expected,
                                                com.tracelink.dnp.utils.parser.JsonObject actual,
                                                boolean skipS3ClientAddedMetadata) {
        List<String> s3ClientAddedMetadata = List.of("ownerId", "contextualOwnerId", "createdByUserId",
                "creationDateTime", "lastUpdatedByUserId", "lastUpdatedDateTime");
        if (skipS3ClientAddedMetadata) {
            s3ClientAddedMetadata.forEach(key -> {
                expected.remove(key);
                actual.remove(key);
            });
        }
        return expected.equals(actual);
    }

    public static Triple<S3TypeEnum, String, String> getS3ObjectPathComponents(String fullKeyWithVersion) {
        var keyRelative = fullKeyWithVersion.substring(
                StringUtils.ordinalIndexOf(fullKeyWithVersion, "/", 3) + 1,
                fullKeyWithVersion.lastIndexOf("#"));
        var s3TypeEnum = S3TypeEnum.valueOf(
                fullKeyWithVersion.substring(0, fullKeyWithVersion.indexOf("/")).toUpperCase());
        var version = fullKeyWithVersion.substring(fullKeyWithVersion.lastIndexOf("#") + 1);
        return Triple.of(s3TypeEnum, keyRelative, version);
    }

    public static void createAllBuckets(S3Client awsS3Client) {
        allBuckets.forEach(bucket -> {
            awsS3Client.createBucket(b -> b.bucket(bucket));
            if (bucketsWithVersioning.contains(bucket)) {
                enableBucketVersioning(bucket);
            }
        });
    }

    public static boolean doesBucketExist(String bucket) {
        return Try.of(() -> {
            awsS3Client.headBucket(b -> b.bucket(bucket));
            return true;
        }).getOrElseGet(throwable -> false);
    }

    public static void enableBucketVersioning(String bucket) {
        awsS3Client.putBucketVersioning(b -> b.bucket(bucket)
                .versioningConfiguration(config -> {
                    config.status(BucketVersioningStatus.ENABLED);
                }));
    }

    public static void disableBucketVersioning(String bucket) {
        awsS3Client.putBucketVersioning(b -> b.bucket(bucket)
                .versioningConfiguration(config -> {
                    config.status(BucketVersioningStatus.SUSPENDED);
                }));
    }

    public static boolean isBucketVersioningEnabled(String bucket) {
        return awsS3Client.getBucketVersioning(b -> b.bucket(bucket)).status() == BucketVersioningStatus.ENABLED;
    }

    public static void deleteAllBuckets() {
        allBuckets.forEach(S3ClientTestBase::deleteBucket);
    }

    public static void deleteBucket(String bucket) {
        if (doesBucketExist(bucket)) {
            clearBucket(bucket).map(cleared -> awsS3Client.deleteBucket(b -> b.bucket(bucket))).get();
        }
    }

    public static void clearAllBuckets() {
        allBuckets.forEach(bucket -> clearBucket(bucket).onFailure(Throwable::printStackTrace).get());
    }

    public static Try<Boolean> clearBucket(String bucket) {
        return Try.of(() -> {
            if (doesBucketExist(bucket)) {
                AtomicReference<List<ObjectIdentifier>> objectIdentifiersList = new AtomicReference<>(new ArrayList<>());
                Delete.Builder deleteBuilder = Delete.builder();
                var listObjectVersionsResponse = awsS3Client.listObjectVersions(b -> b.bucket(bucket));
                List<ObjectIdentifier> objectIdentifiers = listObjectVersionsResponse.versions()
                        .stream()
                        .map(s3ObjectVersion -> ObjectIdentifier.builder()
                                .key(s3ObjectVersion.key())
                                .versionId(s3ObjectVersion.versionId().equals("null") ? null : s3ObjectVersion.versionId())
                                .build())
                        .collect(Collectors.toList());
                objectIdentifiers.addAll(listObjectVersionsResponse.deleteMarkers()
                        .stream()
                        .map(s3ObjectVersion -> ObjectIdentifier.builder()
                                .key(s3ObjectVersion.key())
                                .versionId(s3ObjectVersion.versionId().equals("null") ? null : s3ObjectVersion.versionId())
                                .build())
                        .collect(Collectors.toList()));
                objectIdentifiersList.set(objectIdentifiers);
                if (objectIdentifiersList.get().size() > 0) {
                    var deleteObjectsResponse = awsS3Client.deleteObjects(b -> {
                        b.bucket(bucket)
                                .delete(deleteBuilder
                                        .objects(objectIdentifiersList.get())
                                        .build());
                    });
                }
            }
            return true;
        });
    }

}
