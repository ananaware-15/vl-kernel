//package com.tracelink.dnp.sdk.context.worldview.rx;
//
//import com.tracelink.dnp.api.context.logging.ContextLogger;
//import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
//import com.tracelink.dnp.api.context.worldview.rx.ElasticsearchClientRx;
//import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
//import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
//import com.tracelink.dnp.api.context.worldview.s3.S3Options;
//import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
//import com.tracelink.dnp.sdk.context.ModuleContext;
//import com.tracelink.dnp.sdk.utils.Utils;
//import com.tracelink.dnp.utils.parser.JsonObject;
//import io.reactivex.Single;
//import org.elasticsearch.action.bulk.BulkItemResponse;
//import org.elasticsearch.action.bulk.BulkResponse;
//import org.junit.Assert;
//import org.junit.Before;
//import org.junit.Test;
//import org.junit.runner.RunWith;
//import org.junit.runners.BlockJUnit4ClassRunner;
//import org.mockito.Mockito;
//import org.powermock.api.mockito.PowerMockito;
//import org.powermock.core.classloader.annotations.PowerMockIgnore;
//import org.powermock.core.classloader.annotations.PrepareForTest;
//import org.powermock.modules.junit4.PowerMockRunner;
//import org.powermock.modules.junit4.PowerMockRunnerDelegate;
//import software.amazon.awssdk.services.s3.model.PutObjectResponse;
//import software.amazon.awssdk.services.s3.model.RequestCharged;
//
//import java.time.Instant;
//
//import static org.mockito.ArgumentMatchers.any;
//import static org.mockito.ArgumentMatchers.anyBoolean;
//import static org.mockito.ArgumentMatchers.anyList;
//import static org.mockito.ArgumentMatchers.anyString;
//
//@RunWith(PowerMockRunner.class)
//@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
//@PrepareForTest(TLS3ClientRxImpl.class)
//@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
//public class TLS3ClientRxImplTestUpsert {
//
//    static ElasticsearchClientRx elasticsearchClientRx;
//    static S3ClientRx s3ClientRx;
//    static S3ClientRxImpl s3ClientRxImpl;
//    static TLS3ClientRxImpl tls3ClientRxImpl;
//    static TLS3ClientRx tls3ClientRx;
//    static ContextLogger contextLogger;
//    static ModuleContext moduleContext;
//    static ElasticsearchClientRxImpl elasticsearchClientRxImpl;
//
//    @Before
//    public  void init() throws Exception {
//        intOS();
//        initS3();
//        initTLS3();
//    }
//
//    public static void initS3() {
//        elasticsearchClientRx = Mockito.mock(ElasticsearchClientRx.class);
//        s3ClientRx = Mockito.mock(S3ClientRx.class);
//        tls3ClientRx = new TLS3ClientRxImpl()
//        s3ClientRxImpl = Mockito.mock(S3ClientRxImpl.class);
//
//        tls3ClientRxImpl = Mockito.spy(TLS3ClientRxImpl.class);
//        moduleContext = Mockito.mock(ModuleContext.class);
//        contextLogger = Utils.createStartUpLogger(S3ClientRxImpl.class, moduleContext);
//        Mockito.when(s3ClientRx.upsertModeledObject(any(), anyString(), any(), any())).thenReturn(Single.just(createPutObjectResponse()));
//    }
//
//    private static Single<BulkResponse> mockBulkResponse() {
//        return Single.just(new BulkResponse(new BulkItemResponse[1], 0));
//    }
//
//    public static void intOS() {
//        moduleContext = Mockito.mock(ModuleContext.class);
//        elasticsearchClientRxImpl = Mockito.mock(ElasticsearchClientRxImpl.class);
//        contextLogger = Utils.createStartUpLogger(ElasticsearchClientRxImpl.class, moduleContext);
//        Mockito.when(elasticsearchClientRxImpl.indexInternal(any(), anyList(), any(), any(), anyBoolean())).thenReturn(mockBulkResponse());
//    }
//
//    public static void initTLS3() throws Exception {
//        moduleContext = Mockito.mock(ModuleContext.class);
//        contextLogger = Utils.createStartUpLogger(TLS3ClientRxImpl.class, moduleContext);
//        PowerMockito.mockStatic(TLS3ClientRxImpl.class);
//        tls3ClientRx = new TLS3ClientRxImpl(elasticsearchClientRx, s3ClientRx, contextLogger);
//    }
//
//    private static PutObjectResponse createPutObjectResponse() {
//        return PutObjectResponse.builder()
//                .eTag("my-tag")
//                .expiration(Instant.now().toString())
//                .requestCharged(RequestCharged.REQUESTER)
//                .versionId("version_1")
//                .build();
//    }
//    @Test
//    public void testAUpsert() throws Exception {
//
//        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
//        ESIndexTypeEnum esIndexTypeEnum = ESIndexTypeEnum.MUTABLE;
//        String keyRelative = "keyRelative";
//        JsonObject jsonObject = new JsonObject()
//                .put("schemaId", "user-schema.json")
//                .put("schemaVersion", 1)
//                .put("dataVersion", 123)
//                .put("description", "hello world")
//                .put("data", new JsonObject()
//                        .put("firstName", "Donald")
//                        .put("lastName", "Duck")
//                        .put("phone", "1234567890")
//                        .put("address", new JsonObject()
//                                .put("addressLine1", "123 New Street")
//                                .put("addressLine2", "Suite 100")
//                                .put("city", "Boston")
//                                .put("state", "Massachusetts")
//                                .put("country", "USA")
//                                .put("zip", 12345)
//                        )
//                );
//
//        String expectedId = "DYNAMIC#keyRelative";
//        String expectedTag = "my-tag";
//        String expectedVersionId = "version_1";
//        S3Options s3Options = S3Options.builder().build();
//        Mockito.when(tls3ClientRx.upsertModeledObjectTLS3(any(), anyString(), any(), any(), any(), any())).thenReturn(Single.just(createPutObjectResponse()));
//        tls3ClientRx.upsert(s3TypeEnum, esIndexTypeEnum, keyRelative, jsonObject, s3Options)
//                .doOnSuccess(writeResult1 -> {
//                    Assert.assertEquals(expectedId, writeResult1.documents().get(0).id());
//                    Assert.assertEquals(expectedTag, writeResult1.documents().get(0).s3ETag());
//                    Assert.assertEquals(expectedVersionId, writeResult1.documents().get(0).s3VersionId());
//                }).test()
//                .assertNoErrors();
//    }
//
//    @Test
//    public void testBUpsertError() throws Exception {
//
//        S3TypeEnum s3TypeEnum = S3TypeEnum.DYNAMIC;
//        ESIndexTypeEnum esIndexTypeEnum = ESIndexTypeEnum.MUTABLE;
//        String keyRelative = "keyRelative";
//        JsonObject jsonObject = new JsonObject()
//                .put("schemaId", "user-schema.json")
//                .put("schemaVersion", 1)
//                .put("dataVersion", 123)
//                .put("description", "hello world")
//                .put("data", new JsonObject()
//                        .put("firstName", "Donald")
//                        .put("lastName", "Duck")
//                        .put("phone", "1234567890")
//                        .put("address", new JsonObject()
//                                .put("addressLine1", "123 New Street")
//                                .put("addressLine2", "Suite 100")
//                                .put("city", "Boston")
//                                .put("state", "Massachusetts")
//                                .put("country", "USA")
//                                .put("zip", 12345)
//                        )
//                );
//
//        String expectedId = "DYNAMIC#keyRelative";
//        String expectedTag = "my-tag";
//        String expectedVersionId = "version_1";
//        S3Options s3Options = S3Options.builder().build();
////        Mockito.when(s3ClientRxImpl.upsertModeledObjectTLS3(any(), anyString(), any(), any(), any(), any())).thenReturn(Single.error(new Throwable("Error")));
//        tls3ClientRx.upsert(s3TypeEnum, esIndexTypeEnum, keyRelative, jsonObject, s3Options)
//                .doOnSuccess(writeResult1 -> {
//                    Assert.assertEquals(expectedId, writeResult1.documents().get(0).id());
//                    Assert.assertEquals(expectedTag, writeResult1.documents().get(0).s3ETag());
//                    Assert.assertEquals(expectedVersionId, writeResult1.documents().get(0).s3VersionId());
//                }).test()
//                .assertErrorMessage("Error");
//    }
//
//}
