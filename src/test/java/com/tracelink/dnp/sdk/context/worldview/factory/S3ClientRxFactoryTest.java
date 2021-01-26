package com.tracelink.dnp.sdk.context.worldview.factory;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.S3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImpl;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegator;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxBuilder;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.BDDMockito;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


/**
 * Tests for the S3ClientRxFactory class
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest(AwsHub.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class S3ClientRxFactoryTest {

    @Mock
    private S3Options s3OptionsMock = mock(S3Options.class);
    private static DnpContextRx dnpContextMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientImplMock;
    private static Headers headersMock;
    private static EventHeaders eventHeadersMock;
    private static ContextLogger loggerMock;
    private static S3MetricRegistry s3MetricRegistryMock;
    private static SchemaValidator schemaValidatorMock;
    private static AwsClientConfiguration awsClientConfigurationMock;
    private static S3Configuration s3ConfigurationMock;
    private static Vertx vertxMock;
    private static software.amazon.awssdk.services.s3.S3Client awsS3ClientMock;
    private static S3AsyncClient s3AsyncClientMock;
    private static ModuleContext moduleContextMock;
    private static WvAccessControls wvAccessControlsMock;
    private static TLAuthzTokenClient tlAuthzTokenClientMock;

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
        moduleContextMock = ModuleContext.fromConfig(moduleContextConfig);
        dnpContextMock = mock(DnpContextRx.class);
        headersMock = mock(Headers.class);
        eventHeadersMock = mock(EventHeaders.class);
        loggerMock = mock(ContextLogger.class);
        s3MetricRegistryMock = mock(S3MetricRegistry.class);
        schemaValidatorMock = mock(SchemaValidator.class);
        vertxMock = mock(Vertx.class);
        awsS3ClientMock = mock(software.amazon.awssdk.services.s3.S3Client.class);
        s3AsyncClientMock = mock(S3AsyncClient.class);
        s3ConfigurationMock = mock(S3Configuration.class);
        dnpPolicyClientImplMock = mock(DnpPolicyClientRxImpl.class);
        wvAccessControlsMock = mock(WvAccessControls.class);
        tlAuthzTokenClientMock = mock(TLAuthzTokenClient.class);

        when(dnpContextMock.headers()).thenReturn(headersMock);
        when(headersMock.event()).thenReturn(eventHeadersMock);
        when(eventHeadersMock.dataSpace()).thenReturn("default");
        when(dnpContextMock.log()).thenReturn(loggerMock);
        when(dnpContextMock.policy()).thenReturn((PolicyClientRx)dnpPolicyClientImplMock);

        //create the AwsClientConfiguration mock
        awsClientConfigurationMock = AwsClientConfigRegistry.getConfig(loggerMock, moduleContextMock);

        //mock the hub
        AwsHub awsHubMock = mock(AwsHub.class);
        //mock the 2 aws client types
        S3AsyncClient awsS3AsyncClientMock = Mockito.mock(S3AsyncClient.class);
        S3Client awsS3ClientMock = Mockito.mock(S3Client.class);

        //ensure the hub returns the appropriate aws s3Client.
        when(awsHubMock.getClient(Mockito.anyString(), Mockito.any(S3ClientRxFactory.class),
                                 Mockito.eq(S3AsyncClient.class), Mockito.any(ContextLogger.class))).thenReturn(awsS3AsyncClientMock);

        when(awsHubMock.getClient(Mockito.anyString(), Mockito.any(S3ClientRxFactory.class),
                                  Mockito.eq(S3Client.class), Mockito.any(ContextLogger.class))).thenReturn(awsS3ClientMock);

        //ensure the hub returns the schemaValidator when asked
        when(awsHubMock.getSchemaValidator()).thenReturn(schemaValidatorMock);

        //make the static factory method return our awsHub instance when asked.
        PowerMockito.mockStatic(AwsHub.class);
        BDDMockito.given(AwsHub.getInstance(vertxMock, moduleContextMock, loggerMock)).willReturn(awsHubMock);
    }

    @Test
    public void testCreateClient() {
        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        bldr.withVertx(vertxMock)
            .withModuleContext(moduleContextMock)
            .withDnpHeaderData(DnpHeaderDataAdapter.from(dnpContextMock.headers().event()))
            .withContextLogger(dnpContextMock.log())
            .withPolicyClientRx(dnpContextMock.policy())
            .withWvAccessControls(WvAccessControls.create(tlAuthzTokenClientMock,
                                                          moduleContextMock.isLinking(),
                                                          moduleContextMock.getLinkingOff(), false))
        ;

        try {
            S3ClientRx s3ClientRx = new S3ClientRxFactory(bldr).createClient();
            Assert.assertTrue(s3ClientRx != null);
        } catch (Exception e) {
            Assert.fail("Exception thrown but wasn't expected");
        }
    }

}