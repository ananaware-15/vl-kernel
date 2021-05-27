package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.testcontainers.containers.localstack.LocalStackContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.BucketVersioningStatus;
import software.amazon.awssdk.services.s3.model.PutBucketVersioningRequest;
import software.amazon.awssdk.services.s3.model.VersioningConfiguration;

import java.util.concurrent.ExecutionException;

import static java.lang.String.format;
import static org.mockito.Mockito.mock;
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
//@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientTestBase {
    @ClassRule
    public static LocalStackContainer localstack = new LocalStackContainer()
            .withServices(S3);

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

    public static final Vertx vertx = mock(Vertx.class);

    // these are used by each s3 client
    public static ModuleContext moduleContext;
    public static ContextLogger contextLogger;
    public static AwsClientConfiguration awsClientConfiguration;

    //AWS s3 clients
    @Mock
    protected static S3Client awsS3Client; //synchronous s3Client is used by s3ClientRxImpl in few cases
    @Mock
    protected static S3AsyncClient awsAsyncS3Client;
    protected static S3AsyncClient awsAsyncS3ClientWithVersioning;

    @Before
    public void beforeEach() throws Exception {
        TestUtils.setupThreading();
    }

    @BeforeClass
    public static void before() throws ExecutionException, InterruptedException {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", S3ClientTestBase.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        AwsCredentialsProvider awsCredsProvider = StaticCredentialsProvider.create(AwsBasicCredentials.create(
                localstack.getAccessKey(), localstack.getSecretKey()
        ));
        java.net.URI awsEndpointOverride = localstack.getEndpointOverride(S3);
        String awsRegion = localstack.getRegion();

        //create an asynchronous AWS S3 Client that talks to LocalStack instance
        awsAsyncS3Client = S3AsyncClient
                .builder()
                .endpointOverride(awsEndpointOverride)
                .credentialsProvider(awsCredsProvider)
                .region(Region.of(awsRegion))
                .build();

        awsAsyncS3ClientWithVersioning = S3AsyncClient
                .builder()
                .endpointOverride(awsEndpointOverride)
                .credentialsProvider(awsCredsProvider)
                .region(Region.of(awsRegion))
                .build();

        awsAsyncS3ClientWithVersioning.putBucketVersioning(
                PutBucketVersioningRequest.builder()
                        .versioningConfiguration(VersioningConfiguration.builder()
                                .status(BucketVersioningStatus.ENABLED).build()).build());

        //create a synchronous AWS s3 client that talks to localstack
        awsS3Client = S3Client
                .builder()
                .endpointOverride(awsEndpointOverride)
                .credentialsProvider(awsCredsProvider)
                .region(Region.of(awsRegion))
                .build();

        //in the LocalStack instance create the bucket for these tests
        awsAsyncS3Client.createBucket((b) -> b.bucket("devkubvir-devtest03-dnp-dynamic"));
        awsAsyncS3Client.createBucket((b) -> b.bucket("devkubvir-devtest03-dnp-ephemeral"));
        awsAsyncS3Client.createBucket((b) -> b.bucket("devkubvir-devtest03-dnp-archive"));
        awsAsyncS3Client.createBucket((b) -> b.bucket("devkubvir-devtest03-dnp-static"));
        awsAsyncS3Client.createBucket((b) -> b.bucket("devkubvir-devtest03-dnp-transfer"));
        awsAsyncS3Client.createBucket((b) -> b.bucket("devkubvir-devtest03-dnp-quarantine"));
        awsAsyncS3Client.createBucket((b) -> b.bucket("devkubvir-devtest03-dnp-versioned"));

        // enable versioning for "devkubvir-devtest03-dnp-versioned" bucket
        awsAsyncS3Client.putBucketVersioning(builder -> builder.bucket("devkubvir-devtest03-dnp-versioned")
                .versioningConfiguration(config -> {
                    config.status(BucketVersioningStatus.ENABLED);
                }));

        awsAsyncS3Client.getBucketVersioning(builder -> builder.bucket("devkubvir-devtest03-dnp-versioned"))
                .whenComplete((getBucketVersioningResponse, throwable) -> {
                    Assert.assertNotNull(getBucketVersioningResponse);
                    Assert.assertNotNull(getBucketVersioningResponse.status());
                    Assert.assertEquals(BucketVersioningStatus.ENABLED, getBucketVersioningResponse.status());
                });

        //load the s3 config
        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        JsonObject moduleContextConfig = new JsonObject();
        moduleContextConfig.put("aws", s3config);

        //create the module context
        moduleContext = ModuleContext.fromConfig(moduleContextConfig);
        //create ContextLogger
        contextLogger = Utils.createStartUpLogger(S3ClientImplTest.class, moduleContext);
        //create the AwsClientConfiguration
        awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);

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

}
