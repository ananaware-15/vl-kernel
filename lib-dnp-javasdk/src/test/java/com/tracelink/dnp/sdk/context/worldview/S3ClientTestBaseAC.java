package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxCacheAdapter;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.JsonObject;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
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
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.S3;

/**
 * Base class for s3Client unit test classes with Access Controls enabled.
 * Sets up the LocalStack (stand-in for AWS s3) and the 2 AWS s3 clients that get
 * used by s3ClientImpl and s3ClientRxImpl.
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*",
        "javax.management.*", "javax.net.ssl.*", "javax.crypto.*"})
@PrepareForTest({Schedulers.class})
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientTestBaseAC {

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
//    private static URI awsEndpointOverride = URI.create("http://localhost:4566");
//    private static String awsRegion = "us-east-1";
//    private static String accessKey = "test";
//    private static String secretKey = "test";

    //these are used by each s3 client
    public static DnpContextRx dnpContextRxMock;
    public static ModuleContext moduleContext;
    public static ContextLogger contextLogger;
    public static AwsClientConfiguration awsClientConfiguration;


    public static WorldviewMetricRegistry worldviewMetricRegistry;
    public static ClientSchemaManager clientSchemaManager;

    public static S3ClientRxCacheAdapter cacheAdapterMock = Mockito.mock(S3ClientRxCacheAdapter.class);

    // bucket names
    public static List<String> allBuckets = List.of(
            "devkubvir-devtest03-dnp-dynamic",
            "devkubvir-devtest03-dnp-ephemeral",
            "devkubvir-devtest03-dnp-archive",
            "devkubvir-devtest03-dnp-static",
            "devkubvir-devtest03-dnp-transfer",
            "devkubvir-devtest03-dnp-quarantine",
            "devkubvir-devtest03-dnp-versioned"
    );

    public static List<String> bucketsWithVersioning = List.of(
            "devkubvir-devtest03-dnp-versioned"
    );


    //AWS s3 clients
    protected static S3Client awsS3Client; //synchronous s3Client is used by s3ClientRxImpl in few cases
    protected static S3AsyncClient awsAsyncS3Client;

    protected static final String ownerId = "tracelink";
    protected static String userId = "userId";

    @Before
    public void beforeEach() {
        TestUtils.setupThreading();
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", S3ClientTestBaseAC.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        awsEndpointOverride = localstack.getEndpointOverride(S3);
        awsRegion = localstack.getRegion();
        accessKey = localstack.getAccessKey();
        secretKey = localstack.getSecretKey();

        AwsCredentialsProvider awsCredsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(
                accessKey, secretKey
        ));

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
        clearAllBuckets();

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
        dnpContextRxMock = Mockito.mock(DnpContextRx.class);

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

    protected class TestResult {
        private Object result;
        private Throwable exception;
        private Boolean isEmpty;

        public TestResult(Object result, Throwable exception, Boolean isEmpty) {
            this.result = result;
            this.exception = exception;
            this.isEmpty = isEmpty;
        }

        public Object getResult() {
            return result;
        }

        public Throwable getException() {
            return exception;
        }

        public Boolean getEmpty() {
            return isEmpty;
        }
    }

    public static void createAllBuckets(S3Client awsS3Client) {
        allBuckets.forEach(bucket -> {
            awsS3Client.createBucket(b -> b.bucket(bucket));
            if (bucketsWithVersioning.contains(bucket)) {
                awsS3Client.putBucketVersioning(b -> b.bucket(bucket)
                        .versioningConfiguration(config -> {
                            config.status(BucketVersioningStatus.ENABLED);
                        }));
            }
        });
    }

    public static void clearAllBuckets() {
        Try.run(() -> allBuckets.forEach(bucket -> {
            System.out.println("\nClearing bucket - " + bucket);
            Boolean doesBucketExist = Try.of(() -> {
                awsS3Client.headBucket(b -> b.bucket(bucket));
                return true;
            }).getOrElseGet(throwable -> false);
            if (!doesBucketExist) {
                System.out.println("Bucket does not exist - " + bucket);
            } else {
                AtomicReference<List<ObjectIdentifier>> objectIdentifiersList = new AtomicReference<>(new ArrayList<>());
                Delete.Builder deleteBuilder = Delete.builder();
                if (bucket.contains("versioned")) {
                    var listObjectVersionsResponse = awsS3Client.listObjectVersions(b -> b.bucket(bucket));
                    objectIdentifiersList.set(listObjectVersionsResponse.versions()
                            .stream()
                            .map(s3ObjectVersion -> ObjectIdentifier.builder()
                                    .key(s3ObjectVersion.key())
                                    .versionId(s3ObjectVersion.versionId())
                                    .build())
                            .collect(Collectors.toList()));
                } else {
                    var listObjectsV2Response = awsS3Client.listObjectsV2(b -> b.bucket(bucket));
                    objectIdentifiersList.set(listObjectsV2Response.contents()
                            .stream()
                            .map(s3Object -> ObjectIdentifier.builder()
                                    .key(s3Object.key())
                                    .build())
                            .collect(Collectors.toList()));
                }
                if (objectIdentifiersList.get().size() > 0) {
                    var deleteObjectsResponse = awsS3Client.deleteObjects(b -> {
                        b.bucket(bucket)
                                .delete(deleteBuilder
                                        .objects(objectIdentifiersList.get())
                                        .build());
                    });
                    deleteObjectsResponse.deleted().forEach(deletedObject -> {
                        System.out.println("Deleted key=" + deletedObject.key() + ", versionId=" + deletedObject.versionId());
                    });
                    deleteObjectsResponse.errors().forEach(err -> {
                        System.out.println("Failed to delete key=" + err.key() + ", versionId=" + err.versionId() + ", error=" + err.message());
                    });
                }
                awsS3Client.deleteBucket(b -> b.bucket(bucket));
                System.out.println("Cleared bucket - " + bucket);
            }
        })).onFailure(throwable -> {
            throwable.printStackTrace();
        }).get();
    }

}
