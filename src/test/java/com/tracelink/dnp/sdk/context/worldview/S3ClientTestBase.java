package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.utils.SchedulerHolder;
import com.tracelink.dnp.sdk.utils.Schedulers;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import io.vertx.core.json.JsonObject;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.BDDMockito;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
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

import static java.lang.String.format;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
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
@PrepareForTest({Schedulers.class, SchedulerHolder.class})
public class S3ClientTestBase {
    @ClassRule
    public static LocalStackContainer localstack = new LocalStackContainer()
            .withServices(S3);

    //these are used by each s3 client
    public static ModuleContext moduleContext;
    public static ContextLogger contextLogger;
    public static AwsClientConfiguration awsClientConfiguration;

    //AWS s3 clients
    @Mock
    protected static S3Client awsS3Client; //synchronous s3Client is used by s3ClientRxImpl in few cases
    @Mock
    protected static S3AsyncClient awsAsyncS3Client;

    @BeforeClass
    public static void before() {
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

        SchedulerHolder holder = PowerMockito.mock(SchedulerHolder.class);
        PowerMockito.when(holder.computation()).thenReturn(io.reactivex.schedulers.Schedulers.trampoline());
        PowerMockito.when(holder.io()).thenReturn(io.reactivex.schedulers.Schedulers.trampoline());
        PowerMockito.when(holder.newThread()).thenReturn(io.reactivex.schedulers.Schedulers.trampoline());

        mockStatic(Schedulers.class);
        BDDMockito.given(Schedulers.get(anyString())).willReturn(holder);
        BDDMockito.given(Schedulers.get(any(ModuleContext.class))).willReturn(holder);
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

    public static TLAuthzTokenClient mockOwnerMemberships(String appOwnerId, String appName) {
        TLAuthzTokenClient tokenClient = mock(TLAuthzTokenClient.class);
        when(tokenClient.getMembershipNetworkNodeId(appOwnerId, appName)).thenReturn(Sets.newHashSet(appOwnerId));
        when(tokenClient.getNetworkNodeId()).thenReturn(appOwnerId);
        return tokenClient;
    }
}
