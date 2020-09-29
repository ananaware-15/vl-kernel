package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.worldview.common.S3MetricRegistry;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Tests for the S3ClientImpl class with Access Controls enabled
 */
@Ignore("Ignored until localstack can run on cluster - TLNK-18542")
public class S3ClientImplTestAC extends S3ClientTestBaseAC {

    static String appName = "s3ClientApp-Tester";
    static String dataspace = "default";

    private static S3ClientImpl clientUnderTest1, clientUnderTest2;

    /**
     * Create the s3Client to be tested
     */
    @BeforeClass
    public static void createS3ClientsUnderTest() throws Exception {
        MeterRegistry registry = Mockito.mock(MeterRegistry.class);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions(); //(MicrometerMetricsOptions.class);
        BackendRegistries.setupBackend(options);

        // init s3 metric registry
        s3MetricRegistry = new S3MetricRegistry(S3ClientImpl.class, appName);

        // load schemas
        List<String> schemas = new ArrayList<>();
        String userSchemaStr = ResourceUtils.loadResource("s3/schemas/user-schema.json");
        schemas.add(userSchemaStr);

        schemaValidator = new SchemaValidator();
        Try.run(() -> {
            // init schema validator
            schemaValidator.loadSchema(schemaValidator.toRegistryInfoList(schemas).get());
        }).onFailure(throwable -> {
            System.out.println("Failed to initialize SchemaValidator");
        });

        // mock event headers
        EventHeaders eventHeadersMock = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeadersMock.appName()).thenReturn(appName);
        Mockito.when(eventHeadersMock.dataSpace()).thenReturn(dataspace);
        Mockito.when(eventHeadersMock.ownerId()).thenReturn(client1_networkNodeId1);

        boolean isLinkingOn = true;
        Set<String> linkingOffObjectTypes = new HashSet<>();

        S3ClientImpl client = new S3ClientImpl(
                Vertx.vertx(),
                eventHeadersMock,
                awsClientConfiguration,
                awsS3Client,
                awsAsyncS3Client,
                s3MetricRegistry,
                schemaValidator,
                contextLogger,
                isLinkingOn,
                linkingOffObjectTypes);

        Map<String, String> metadata = new HashMap<>();
        metadata.put("schemaId", "user-schema.json");
        metadata.put("schemaVersion", "1");
        metadata.put("ownerId", "tracelink");
        metadata.put("partnerNodeId", client1_networkNodeId1);

        clientUnderTest1 = Mockito.spy(client);
        PowerMockito.doReturn(true)
                .when((BaseS3Client) clientUnderTest1, "hasOwnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(true)
                .when((BaseS3Client) clientUnderTest1, "hasPartnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(Single.just(metadata))
                .when(clientUnderTest1, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());

        clientUnderTest2 = Mockito.spy(client);
        PowerMockito.doReturn(false)
                .when((BaseS3Client) clientUnderTest2, "hasOwnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(false)
                .when((BaseS3Client) clientUnderTest2, "hasPartnerAccess", Mockito.anyString(), Mockito.any());
        PowerMockito.doReturn(Single.just(metadata))
                .when(clientUnderTest2, "getObjectMetadata", Mockito.anyString(), Mockito.anyString());
    }

    @Test
    public void testGetModeledObject_hasAccess() {
        System.out.println("-- testGetModeledObject_hasAccess --");
        String testKey = "testGetModeledObject_hasAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        try {
            Try<PutObjectResponse> response =
                    clientUnderTest1.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build());
            Assert.assertNotNull(response);
            Assert.assertNotNull(response.get().eTag());
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail();
        }

        // try to get the object
        try {
            JsonObject result = clientUnderTest1.getModeledObject(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNotNull(result);
            Assert.assertNotNull(result.getMap());
            System.out.println(result.getMap());
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail();
        }
    }

    @Test
    public void testGetModeledObject_hasNoAccess() {
        System.out.println("-- testGetModeledObject_hasNoAccess --");
        String testKey = "testGetModeledObject_hasNoAccess";

        JsonObject jsonObject = getJsonObject();

        // put the object
        try {
            Try<PutObjectResponse> response =
                    clientUnderTest2.putModeledObject(S3TypeEnum.DYNAMIC, testKey, jsonObject, S3Options.builder().build());
            Assert.assertNotNull(response);
            Assert.assertNotNull(response.get().eTag());
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail();
        }

        // try to get the object -> should be null
        try {
            JsonObject result = clientUnderTest2.getModeledObject(S3TypeEnum.DYNAMIC, testKey).get();
            Assert.assertNull(result);
        } catch (Exception e) {
            e.printStackTrace();
            Assert.fail();
        }
    }

    public JsonObject getJsonObject() {
        return new JsonObject()
                .put("schemaId", "user-schema.json")
                .put("schemaVersion", 1)
                .put("data", new JsonObject()
                        .put("partnerNodeId", client1_networkNodeId1)
                        .put("firstName", "Mickey")
                        .put("lastName", "Mouse")
                        .put("phone", "1234567890")
                        .put("address", new JsonObject()
                                .put("addressLine1", "123 New Street")
                                .put("addressLine2", "Suite 100")
                                .put("city", "Boston")
                                .put("state", "Massachusetts")
                                .put("country", "USA")
                                .put("zip", 12345)
                        )
                );
    }

}