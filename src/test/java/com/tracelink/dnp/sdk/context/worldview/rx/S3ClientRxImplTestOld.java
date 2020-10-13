package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.json.JsonObject;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.spy;

/**
 * Test class for S3 client Rx implementation.
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class,
        S3Client.class, S3AsyncClient.class,
        S3ClientBuilder.class, S3AsyncClientBuilder.class})
public class S3ClientRxImplTestOld {

    private static final String MOCK_DEPLOYMENT_ID = "mockDeploymentId";
    private static final String MOCK_MODULE_NAME = "ammodule";
    private static final String MOCK_PROVIDER = "tracelink";
    private static final String MOCK_BUILD_NAME = "ambuild";
    private static final String MOCK_APPLICATION_NAME = "application-manager";

    private static final String MOCK_S3_BUCKET = "platinum-olymtest01-dnp-dynamic";
    private static final String MOCK_SEED_FILE_PATH = "seeddata/applicationmanagerdep-seed.json";
    private static final String MOCK_INITIAL_OUTBOUND_DATASPACE = "default";
    private static final String MOCK_INITIAL_OWNER = "prometheus";
    public static final String DATASPACE = "dataspace";
    public static final String APP_NAME = "app-name";
    public static final String AWS_SERVICE_EXCEPTION = "aws service exception.";
    public static final String NO_SUCH_ELEMENT_EXCEPTION = "Predicate does not hold for ";

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static S3ClientRxImpl s3ClientRxImpl;
    private static S3ClientRxImpl spiedS3ClientRxImpl;
    private static S3Client s3Client;
    private static S3AsyncClient s3AsyncClient;
    private static S3ClientBuilder s3ClientBuilder;
    private static S3AsyncClientBuilder s3AsyncClientBuilder;
    private static Vertx vertx;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", S3ClientRxImplTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", S3ClientRxImplTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.fromConfig(config);
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        s3Client = PowerMockito.mock(S3Client.class);
        PowerMockito.when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenReturn(PutObjectResponse.builder().build());
        PowerMockito.when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
                .thenReturn(ResponseBytes.fromByteArray(GetObjectResponse.builder().build(), new byte[]{0, 1}));
        PowerMockito.when(s3Client.headObject(any(HeadObjectRequest.class))).thenReturn(HeadObjectResponse.builder().build());

        s3ClientBuilder = PowerMockito.mock(S3ClientBuilder.class);
        PowerMockito.when(s3ClientBuilder.credentialsProvider(any(AwsCredentialsProvider.class))).thenReturn(s3ClientBuilder);
        PowerMockito.when(s3ClientBuilder.overrideConfiguration(any(ClientOverrideConfiguration.class))).thenReturn(s3ClientBuilder);
        PowerMockito.when(s3ClientBuilder.region(any(Region.class))).thenReturn(s3ClientBuilder);
        doReturn(s3Client).when(s3ClientBuilder).build();

        PowerMockito.mockStatic(S3Client.class);
        PowerMockito.when(S3Client.builder()).thenReturn(s3ClientBuilder);

        s3AsyncClient = PowerMockito.mock(S3AsyncClient.class);

        s3AsyncClientBuilder = PowerMockito.mock(S3AsyncClientBuilder.class);
        PowerMockito.when(s3AsyncClientBuilder.credentialsProvider(any(AwsCredentialsProvider.class))).thenReturn(s3AsyncClientBuilder);
        PowerMockito.when(s3AsyncClientBuilder.overrideConfiguration(any(ClientOverrideConfiguration.class))).thenReturn(s3AsyncClientBuilder);
        PowerMockito.when(s3AsyncClientBuilder.region(any(Region.class))).thenReturn(s3AsyncClientBuilder);
        doReturn(s3Client).when(s3ClientBuilder).build();

        PowerMockito.mockStatic(S3AsyncClient.class);
        PowerMockito.when(S3AsyncClient.builder()).thenReturn(s3AsyncClientBuilder);
        PowerMockito.when(s3AsyncClientBuilder.build()).thenReturn(s3AsyncClient);

        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(APP_NAME);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(DATASPACE);

        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        S3MetricRegistry s3MetricRegistry =
                new S3MetricRegistry(S3ClientRxImplTestOld.class, APP_NAME);

        AwsClientConfiguration awsClientConfig = AwsClientConfigRegistry.getConfig(contextLogger,
                ModuleContext.fromConfig(new JsonObject()));
        vertx = mock(Vertx.class);

        boolean isLinkingOn = false;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        TLAuthzTokenClient tokenClientMock = Mockito.mock(TLAuthzTokenClient.class);
        WvAccessControls wvAccessControls = WvAccessControls.create(tokenClientMock, isLinkingOn, linkingOffObjectTypes);
        dnpPolicyClientRxImplMock = Mockito.mock(DnpPolicyClientRxImpl.class);

        s3ClientRxImpl = new S3ClientRxImpl(
                vertx,
                DnpHeaderDataAdapter.from(eventHeadersMock),
                awsClientConfig,
                s3Client,
                s3AsyncClient,
                s3MetricRegistry,
                new SchemaValidator(),
                dnpPolicyClientRxImplMock,
                wvAccessControls,
                contextLogger);

        spiedS3ClientRxImpl = spy(s3ClientRxImpl);
    }

    @Ignore
    @Test
    public void putStringSuccessObjectDoesNotExistSuccessTest() {
        PowerMockito.when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("No such key.").build());
        spiedS3ClientRxImpl.putString(S3TypeEnum.DYNAMIC, "relativeKey", "input")
                .test()
                .assertNoErrors();
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Ignore
    @Test
    public void putStringObjectExistsTest() {
        String input = "input";
        spiedS3ClientRxImpl.putString(S3TypeEnum.DYNAMIC, "relativeKey", input)
                .test()
                .assertFailure(err -> (NO_SUCH_ELEMENT_EXCEPTION + input.length()).equals(err.getMessage()));
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(0)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Ignore
    @Test
    public void putStringSuccessTest() throws InterruptedException {
        PowerMockito.when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("No such key.").build());
        spiedS3ClientRxImpl.putString(S3TypeEnum.DYNAMIC, "relativeKey", "input")
                .test()
                .assertNoErrors();
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Ignore
    @Test
    public void putStringFailureTest() {
        PowerMockito.when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("No such key.").build());
        PowerMockito.when(s3Client.putObject(any(PutObjectRequest.class), any(RequestBody.class)))
                .thenThrow(AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build());

        spiedS3ClientRxImpl.putString(S3TypeEnum.DYNAMIC, "relativeKey", "input")
                .test()
                .assertFailure(err -> AWS_SERVICE_EXCEPTION.equals(err.getMessage()));
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Ignore
    @Test
    public void getStringObjectDoesExistSuccessTest() {
        spiedS3ClientRxImpl.getString(S3TypeEnum.DYNAMIC, "relativeKey")
                .test()
                .assertNoErrors();
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(1)).getObject(any(GetObjectRequest.class), any(ResponseTransformer.class));
    }

    @Ignore
    @Test
    public void getStringObjectDoesNotExistFailureTest() {
        PowerMockito.when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("No such key.").build());

        spiedS3ClientRxImpl.getString(S3TypeEnum.DYNAMIC, "relativeKey")
                .test()
                .assertNoErrors();
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(0)).getObject(any(GetObjectRequest.class), any(ResponseTransformer.class));
    }

    @Ignore
    @Test
    public void getStringSuccessTest() {
        spiedS3ClientRxImpl.getString(S3TypeEnum.DYNAMIC, "relativeKey")
                .test()
                .assertNoErrors();
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(1)).getObject(any(GetObjectRequest.class), any(ResponseTransformer.class));
    }

    @Ignore
    @Test
    public void getStringFailureTest() {
        PowerMockito.when(s3Client.getObject(any(GetObjectRequest.class), any(ResponseTransformer.class)))
                .thenThrow(AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build());

        spiedS3ClientRxImpl.getString(S3TypeEnum.DYNAMIC, "relativeKey")
                .test()
                .assertFailure(err -> AWS_SERVICE_EXCEPTION.equals(err.getMessage()));
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(1)).getObject(any(GetObjectRequest.class), any(ResponseTransformer.class));
    }

    @Ignore
    @Test
    public void updateStringObjectDoesExistSuccessTest() {
        spiedS3ClientRxImpl.updateString(S3TypeEnum.DYNAMIC, "relativeKey", "input")
                .test()
                .assertNoErrors();
        verify(s3Client, times(2)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(1)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }

    @Ignore
    @Test
    public void updateStringObjectDoesNotExistTest() {
        PowerMockito.when(s3Client.headObject(any(HeadObjectRequest.class)))
                .thenThrow(NoSuchKeyException.builder().message("No such key.").build());

        spiedS3ClientRxImpl.updateString(S3TypeEnum.DYNAMIC, "relativeKey", "input")
                .test()
                .assertNoErrors();
        verify(s3Client, times(1)).headObject(any(HeadObjectRequest.class));
        verify(s3Client, times(0)).putObject(any(PutObjectRequest.class), any(RequestBody.class));
    }


    /**************
     * Helper methods
     */

    private static Map<String, Object> getMockDefaultConfigMap() {
        Map<String, Object> defaultConfigMap = new HashMap<>();
        Map<String, Object> moduleConfigMap = new HashMap<>();
        moduleConfigMap.put("s3bucket", MOCK_S3_BUCKET);
        moduleConfigMap.put("seedFilePath", MOCK_SEED_FILE_PATH);
        moduleConfigMap.put("initialOutboundDataSpace", MOCK_INITIAL_OUTBOUND_DATASPACE);
        moduleConfigMap.put("initialOwner", MOCK_INITIAL_OWNER);
        defaultConfigMap.put("deploymentId", MOCK_DEPLOYMENT_ID);
        defaultConfigMap.put("moduleName", MOCK_MODULE_NAME);
        defaultConfigMap.put("provider", MOCK_PROVIDER);
        defaultConfigMap.put("buildName", MOCK_BUILD_NAME);
        defaultConfigMap.put("appName", MOCK_APPLICATION_NAME);
        defaultConfigMap.put("moduleConfigMap", moduleConfigMap);
        return defaultConfigMap;
    }

}