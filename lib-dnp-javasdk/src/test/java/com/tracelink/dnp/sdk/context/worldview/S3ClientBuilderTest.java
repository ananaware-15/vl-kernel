package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.DnpPolicyClientImpl;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.WorldviewMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mock;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


/**
 * Tests for the S3ClientRxImpl class
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientBuilderTest {
    static S3ClientBuilder s3ClientBuilderUnderTest;
    static String appName = "s3ClientApp-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";

    private static MeterRegistry registry;


    public static final String AWS_SERVICE_EXCEPTION = "aws service exception.";

    @Mock
    private S3Options s3OptionsMock = mock(S3Options.class);
    private static DnpContext dnpContextMock;
    private static DnpPolicyClientImpl dnpPolicyClientImplMock;
    private static Headers headersMock;
    private static EventHeaders eventHeadersMock;
    private static ContextLogger loggerMock;
    private static WorldviewMetricRegistry worldviewMetricRegistryMock;
    private static ClientSchemaManager clientSchemaManagerMock;
    private static AwsClientConfiguration awsClientConfigurationMock;
    private static S3Configuration s3ConfigurationMock;
    private static Vertx vertxMock;
    private static software.amazon.awssdk.services.s3.S3Client awsS3ClientMock;
    private static S3AsyncClient s3AsyncClientMock;
    private static ModuleContext moduleContextMock;
    private static WvAccessControls wvAccessControlsMock;

    /**
     * Create the s3ClientRxBuilder to be tested
     */
    @Before
    public void createS3ClientRxBuilderUnderTest() {
        //load the s3 config
        String s3config = ResourceUtils.loadResource("/unittest-s3-config.json");
        JsonObject moduleContextConfig = new JsonObject();
        moduleContextConfig.put("aws", s3config);

        //create the module context
        moduleContextMock = ModuleContext.builder(moduleContextConfig).build();
        dnpContextMock = mock(DnpContext.class);
        headersMock = mock(Headers.class);
        eventHeadersMock = mock(EventHeaders.class);
        loggerMock = mock(ContextLogger.class);
        worldviewMetricRegistryMock = mock(WorldviewMetricRegistry.class);
        clientSchemaManagerMock = mock(ClientSchemaManager.class);
        vertxMock = mock(Vertx.class);
        awsS3ClientMock = mock(software.amazon.awssdk.services.s3.S3Client.class);
        s3AsyncClientMock = mock(S3AsyncClient.class);
        s3ConfigurationMock = mock(S3Configuration.class);
        dnpPolicyClientImplMock = mock(DnpPolicyClientImpl.class);
        wvAccessControlsMock = mock(WvAccessControls.class);

        when(dnpContextMock.headers()).thenReturn(headersMock);
        when(headersMock.event()).thenReturn(eventHeadersMock);
        when(dnpContextMock.log()).thenReturn(loggerMock);
        when(dnpContextMock.policy()).thenReturn(dnpPolicyClientImplMock);

        //create the AwsClientConfiguration
        awsClientConfigurationMock = AwsClientConfigRegistry.getConfig(loggerMock, moduleContextMock);

        s3ClientBuilderUnderTest = new S3ClientBuilder();
    }

    @Test
    public void testWithStatements() {
        S3ClientBuilder temp = null;

        temp = s3ClientBuilderUnderTest.withSchemaValidator(clientSchemaManagerMock);
        Assert.assertEquals(temp.getClientSchemaManager(), clientSchemaManagerMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withPolicyClient(dnpPolicyClientImplMock);
        Assert.assertEquals(temp.getPolicyClient(), dnpPolicyClientImplMock);
        Assert.assertEquals(false, temp.isReady());

        DnpHeaderData headerData = DnpHeaderDataAdapter.from(eventHeadersMock);
        temp = s3ClientBuilderUnderTest.withDnpHeaderData(headerData);
        Assert.assertEquals(temp.getDnpHeaderData(), headerData);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withContextLogger(loggerMock);
        Assert.assertEquals(temp.getContextLogger(), loggerMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withWorldviewMetricRegistry(worldviewMetricRegistryMock);
        Assert.assertEquals(temp.getWorldviewMetricRegistry(), worldviewMetricRegistryMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withS3Client(awsS3ClientMock);
        Assert.assertEquals(temp.getS3Client(), awsS3ClientMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withS3AsyncClient(s3AsyncClientMock);
        Assert.assertEquals(temp.getS3AsyncClient(), s3AsyncClientMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withAwsClientConfiguration(awsClientConfigurationMock);
        Assert.assertEquals(temp.getAwsClientConfiguration(), awsClientConfigurationMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withModuleContext(moduleContextMock);
        Assert.assertEquals(temp.getModuleContext(), moduleContextMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withWvAccessControls(wvAccessControlsMock);
        Assert.assertEquals(temp.getWvAccessControls(), wvAccessControlsMock);
        Assert.assertEquals(false, temp.isReady());

        temp = s3ClientBuilderUnderTest.withVertx(vertxMock);
        Assert.assertEquals(temp.getVertx(), vertxMock);
        Assert.assertEquals(true, temp.isReady());
    }

    @Test
    public void testBuild_ReturnsImplWhenPopulated() {
        S3ClientBuilder temp = this.getFullyPopulatedBuilder();

        try {
            S3Client impl = temp.build();
            Assert.assertNotNull(impl);
            Assert.assertTrue("builder didn't return S3ClientImpl instance", impl instanceof S3ClientImpl);
        } catch (Exception e) {
            Assert.fail("Unexpected exception thrown " + e.getMessage());
        }
    }

    @Test
    public void testBuild_ThrowsExceptionWhenNotPopulated() {
        ClientSchemaManager clientSchemaManagerMock = mock(ClientSchemaManager.class);
        S3ClientBuilder temp = s3ClientBuilderUnderTest.withSchemaValidator(clientSchemaManagerMock);
        Assert.assertEquals(temp.getClientSchemaManager(), clientSchemaManagerMock);

        try {
            S3Client impl = temp.build();
            Assert.fail("Expected exception but didn't get it");
        } catch (Exception e) {
            Assert.assertTrue(e instanceof IllegalStateException);
            Assert.assertTrue(e.getMessage().startsWith("Cannot build S3ClientImpl,"));
        }
    }

    @Test
    public void testToString_WhenLogReturnsNull() {
        ClientSchemaManager clientSchemaManagerMock = mock(ClientSchemaManager.class);
        S3ClientBuilder temp = s3ClientBuilderUnderTest.withSchemaValidator(clientSchemaManagerMock);
        Assert.assertEquals(temp.getClientSchemaManager(), clientSchemaManagerMock);

        try {
            S3Client impl = temp.build();
            Assert.fail("Expected exception but didn't get it");
        } catch (Exception e) {
            Assert.assertTrue(e instanceof IllegalStateException);
            Assert.assertTrue(e.getMessage().startsWith("Cannot build S3ClientImpl,"));
            Assert.assertTrue(temp.toString().startsWith("S3ClientBuilder{ contextLogger=null"));
        }
    }

    private S3ClientBuilder getFullyPopulatedBuilder() {
        S3ClientBuilder bldr = new S3ClientBuilder();
        bldr.withSchemaValidator(clientSchemaManagerMock)
                .withWorldviewMetricRegistry(worldviewMetricRegistryMock)
                .withS3Client(awsS3ClientMock)
                .withS3AsyncClient(s3AsyncClientMock)
                .withAwsClientConfiguration(awsClientConfigurationMock)
                .withVertx(vertxMock)
                .withContextLogger(loggerMock)
                .withDnpHeaderData(DnpHeaderDataAdapter.from(eventHeadersMock))
                .withPolicyClient(dnpPolicyClientImplMock)
                .withModuleContext(moduleContextMock)
                .withWvAccessControls(wvAccessControlsMock);
        return bldr;
    }
}