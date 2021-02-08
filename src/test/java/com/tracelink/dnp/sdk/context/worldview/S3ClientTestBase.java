package com.tracelink.dnp.sdk.context.worldview;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.api.context.transport.rx.MessageClientRx;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.MessageClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.utils.SchedulerHolder;
import com.tracelink.dnp.sdk.utils.Schedulers;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.rules.TestName;
import org.mockito.BDDMockito;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.testcontainers.containers.localstack.LocalStackContainer;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.Map;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static java.lang.String.format;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.S3;

/**
 * Base class for s3Client unit test classes.
 * Sets up the LocalStack (stand-in for AWS s3) and the 2 AWS s3 clients that get
 * used by s3ClientImpl and s3ClientRxImpl.
 */
@PrepareForTest({Schedulers.class, SchedulerHolder.class})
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
