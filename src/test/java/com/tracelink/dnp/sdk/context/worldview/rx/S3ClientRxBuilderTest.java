package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.policy.rx.DnpPolicyClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.BaseS3ClientBuilder;
import com.tracelink.dnp.sdk.context.worldview.S3ClientImplTest;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderDataAdapter;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.testcontainers.shaded.org.yaml.snakeyaml.events.Event;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;

import java.util.Set;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;


/**
 * Tests for the S3ClientRxImpl class
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientRxBuilderTest  {
    static S3ClientRx s3ClientRxUnderTest;
    static S3ClientRxBuilder s3ClientRxBuilderUnderTest;
    static String appName = "s3ClientAppRx-Tester";
    static String dataspace = "default";
    static String ownerId = "tracelink";

    private static MeterRegistry registry;


    public static final String AWS_SERVICE_EXCEPTION = "aws service exception.";

    @Mock
    private S3Options s3OptionsMock = mock(S3Options.class);
    private static DnpContextRx dnpContextRxMock;
    private static DnpPolicyClientRxImpl dnpPolicyClientRxImplMock;
    private static Headers headersMock;
    private static EventHeaders eventHeadersMock;
    private static ContextLogger loggerMock;
    private static S3MetricRegistry s3MetricRegistryMock;
    private static SchemaValidator schemaValidatorMock;
    private static AwsClientConfiguration awsClientConfigurationMock;
    private static S3Configuration s3ConfigurationMock;
    private static Vertx vertxMock;
    private static S3Client s3ClientMock;
    private static S3AsyncClient s3AsyncClientMock;
    private static ModuleContext moduleContextMock;
    private static TLAuthzTokenClient tlAuthzTokenClientMock;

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
        moduleContextMock = ModuleContext.fromConfig(moduleContextConfig);
        dnpContextRxMock = mock(DnpContextRx.class);
        headersMock = mock(Headers.class);
        eventHeadersMock = mock(EventHeaders.class);
        loggerMock = mock(ContextLogger.class);
        s3MetricRegistryMock = mock(S3MetricRegistry.class);
        schemaValidatorMock = mock(SchemaValidator.class);
        vertxMock = mock(Vertx.class);
        s3ClientMock = mock(S3Client.class);
        s3AsyncClientMock = mock(S3AsyncClient.class);
        s3ConfigurationMock = mock(S3Configuration.class);
        dnpPolicyClientRxImplMock = mock(DnpPolicyClientRxImpl.class);
        tlAuthzTokenClientMock = mock(TLAuthzTokenClient.class);

        when(dnpContextRxMock.headers()).thenReturn(headersMock);
        when(headersMock.event()).thenReturn(eventHeadersMock);
        when(dnpContextRxMock.log()).thenReturn(loggerMock);
        when(dnpContextRxMock.policy()).thenReturn(dnpPolicyClientRxImplMock);

        //create the AwsClientConfiguration
        awsClientConfigurationMock = AwsClientConfigRegistry.getConfig(loggerMock, moduleContextMock);

        s3ClientRxBuilderUnderTest = new S3ClientRxBuilder(vertxMock,moduleContextMock,
                                                           DnpHeaderDataAdapter.from(eventHeadersMock),
                                                           loggerMock,
                                                           WvAccessControls.create(tlAuthzTokenClientMock,
                                                                   false,
                                                                   Set.<String>of(),
                                                                   loggerMock));
    }

    @Test
    public void testWithStatements() {
        S3ClientRxBuilder temp = this.getEmptyBuilder();

        temp = temp.withSchemaValidator(schemaValidatorMock);
        Assert.assertEquals(temp.getSchemaValidator(),schemaValidatorMock);
        Assert.assertEquals(false, temp.isReady());

        temp = temp.withPolicyClientRx(dnpPolicyClientRxImplMock);
        Assert.assertEquals(false, temp.isReady());

        temp = temp.withS3MetricRegistry(s3MetricRegistryMock);
        Assert.assertEquals(temp.getS3MetricRegistry(),s3MetricRegistryMock);
        Assert.assertEquals(false, temp.isReady());

        temp = temp.withS3Client(s3ClientMock);
        Assert.assertEquals(temp.getS3Client(),s3ClientMock);
        Assert.assertEquals(false, temp.isReady());

        temp = temp.withS3AsyncClient(s3AsyncClientMock);
        Assert.assertEquals(temp.getS3AsyncClient(),s3AsyncClientMock);
        Assert.assertEquals(false, temp.isReady());

        temp = temp.withAwsClientConfiguration(awsClientConfigurationMock);
        Assert.assertEquals(temp.getAwsClientConfiguration(),awsClientConfigurationMock);
        Assert.assertEquals(false, temp.isReady());

        temp = temp.withContextLogger(loggerMock);
        temp = temp.withModuleContext(moduleContextMock);
        temp = temp.withDnpHeaderData(DnpHeaderDataAdapter.from(eventHeadersMock));
        temp = temp.withWvAccessControls(WvAccessControls.create(tlAuthzTokenClientMock,
                false,
                Set.<String>of(),
                loggerMock));
        Assert.assertEquals(false, temp.isReady());

        //add final required fields, isReady should return true
        temp = temp.withVertx(vertxMock);
        Assert.assertEquals(temp.getVertx(),vertxMock);
        Assert.assertEquals(true, temp.isReady());
    }

    @Test
    public void testBuild_ReturnsImplWhenPopulated() {
        S3ClientRxBuilder temp = this.getFullyPopulatedBuilder();

        try {
            S3ClientRx impl = temp.build();
            Assert.assertNotNull(impl);
            Assert.assertTrue("builder didn't return S3ClientRxImpl instance", impl instanceof S3ClientRxImpl);
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail("Unexpected exception thrown " + e.getMessage());
        }
    }

    @Test
    public void testBuild_ThrowsExceptionWhenNotPopulated() {
        SchemaValidator schemaValidatorMock = mock(SchemaValidator.class);
        S3ClientRxBuilder temp = s3ClientRxBuilderUnderTest.withSchemaValidator(schemaValidatorMock);
        Assert.assertEquals(temp.getSchemaValidator(),schemaValidatorMock);

        try {
            S3ClientRx impl = temp.build();
            Assert.fail("Expected exception but didn't get it");
        } catch (Exception e) {
            Assert.assertTrue(e instanceof IllegalStateException);
            Assert.assertTrue(e.getMessage().startsWith("Cannot build S3ClientRxImpl,"));
        }
    }

    @Test
    public void testToString_WhenLogReturnsNull() {
        SchemaValidator schemaValidatorMock = mock(SchemaValidator.class);
        S3ClientRxBuilder temp = s3ClientRxBuilderUnderTest.withSchemaValidator(schemaValidatorMock);
        Assert.assertEquals(temp.getSchemaValidator(),schemaValidatorMock);

        try {
            S3ClientRx impl = temp.build();
            Assert.fail("Expected exception but didn't get it");
        } catch (Exception e) {
            Assert.assertTrue(e instanceof IllegalStateException);
            Assert.assertTrue(e.getMessage().startsWith("Cannot build S3ClientRxImpl,"));
            Assert.assertTrue(temp.toString().startsWith("S3ClientRxBuilder{ contextLogger="));
        }
    }

    private S3ClientRxBuilder getEmptyBuilder() {
        S3ClientRxBuilder bldr = new S3ClientRxBuilder();
        return bldr;
    }

    private S3ClientRxBuilder getFullyPopulatedBuilder() {
        S3ClientRxBuilder bldr = new S3ClientRxBuilder(vertxMock, moduleContextMock,
                                                       DnpHeaderDataAdapter.from(eventHeadersMock),
                                                       loggerMock,
                                                       WvAccessControls.create(tlAuthzTokenClientMock,
                                                               false,
                                                               Set.<String>of(),
                                                               loggerMock));
        bldr.withPolicyClientRx(dnpPolicyClientRxImplMock)
            .withSchemaValidator(schemaValidatorMock)
               .withS3MetricRegistry(s3MetricRegistryMock)
               .withS3Client(s3ClientMock)
               .withS3AsyncClient(s3AsyncClientMock)
               .withAwsClientConfiguration(awsClientConfigurationMock);
        return bldr;
    }
}