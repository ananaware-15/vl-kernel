package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wv.utils.schema.SchemaType;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.BDDMockito;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


/**
 * Tests for the S3ClientRxFactory class
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest(AwsHub.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
public class S3ClientRxFactoryTest {

    @Mock
    private static DnpContextRx dnpContextMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientImplMock;
    private static Headers headersMock;
    private static EventHeaders eventHeadersMock;
    private static ContextLogger loggerMock;
    private static WorldviewMetricRegistry worldviewMetricRegistryMock;
    private static ClientSchemaManager clientSchemaManagerMock;
    private static AwsClientConfiguration awsClientConfigurationMock;
    private static Vertx vertxMock;
    private static software.amazon.awssdk.services.s3.S3Client awsS3ClientMock;
    private static S3AsyncClient s3AsyncClientMock;
    private static ModuleContext moduleContextMock;
    private static TLAuthzTokenClient tlAuthzTokenClientMock;
    private static AwsHub awsHubMock;

    /**
     * Create the s3ClientRxBuilder to be tested
     */
    @Before
    public void createMocks() {
        //load the s3 config
        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        JsonObject moduleContextConfig = new JsonObject();
        moduleContextConfig.put("aws", s3config);

        //create the module context
        moduleContextMock = ModuleContext.builder(moduleContextConfig).build();
        dnpContextMock = mock(DnpContextRx.class);
        headersMock = mock(Headers.class);
        eventHeadersMock = mock(EventHeaders.class);
        loggerMock = mock(ContextLogger.class);
        worldviewMetricRegistryMock = mock(WorldviewMetricRegistry.class);
        clientSchemaManagerMock = mock(ClientSchemaManager.class);
        vertxMock = mock(Vertx.class);
        awsS3ClientMock = mock(software.amazon.awssdk.services.s3.S3Client.class);
        s3AsyncClientMock = mock(S3AsyncClient.class);
        dnpPolicyClientImplMock = mock(DnpPolicyClientRxImpl.class);
        tlAuthzTokenClientMock = mock(TLAuthzTokenClient.class);

        when(dnpContextMock.headers()).thenReturn(headersMock);
        when(headersMock.event()).thenReturn(eventHeadersMock);
        when(eventHeadersMock.dataSpace()).thenReturn("default");
        when(dnpContextMock.log()).thenReturn(loggerMock);
        when(dnpContextMock.policy()).thenReturn((PolicyClientRx)dnpPolicyClientImplMock);

        //create the AwsClientConfiguration mock
        awsClientConfigurationMock = AwsClientConfigRegistry.getConfig(loggerMock, moduleContextMock);

        //mock the hub
        awsHubMock = mock(AwsHub.class);

        //ensure the hub returns the clientSchemaManager when asked
        when(awsHubMock.getSchemaValidator(com.tracelink.wv.utils.common.schema.SchemaType.S3)).thenReturn(clientSchemaManagerMock);

        //make the static factory method return our awsHub instance when asked.
        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertxMock, moduleContextMock, loggerMock)).willReturn(awsHubMock);
    }

    @Test
    public void testCreateRxClient() {
        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertxMock)
                .withModuleContext(moduleContextMock)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextMock.headers().event()))
                .withContextLogger(dnpContextMock.log())
                .withPolicyClientRx(dnpContextMock.policy())
                .withAwsClientConfiguration(awsClientConfigurationMock)
                .withSchemaValidator(awsHubMock.getSchemaValidator(com.tracelink.wv.utils.common.schema.SchemaType.S3))
                .withS3Client(awsS3ClientMock)
                .withS3AsyncClient(s3AsyncClientMock)
                .withWorldviewMetricRegistry(worldviewMetricRegistryMock)
                .withDnpContextRx(dnpContextMock)
                .withWvAccessControls(WvAccessControls.create(tlAuthzTokenClientMock,
                        moduleContextMock.isLinking(),
                        moduleContextMock.getLinkingOff(),
                        dnpContextMock.log()));

        try {
            var s3ClientRx = new S3ClientRxFactory(bldr).createClient();
            Assert.assertTrue(s3ClientRx != null);

        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail("Exception thrown but wasn't expected");
        }
    }

}