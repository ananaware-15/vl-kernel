package com.tracelink.dnp.sdk.context.cache.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.cache.RemoveFromCacheRepo;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Optional;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class InstanceCacheClientImplTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/cache/cacheInEventHandlerTest.js";
    private static final String cacheName = "mod_manid";
    private TLDBClientRx tldbClient;

    @Spy
    private DnpContextRx contextSpy;

    public InstanceCacheClientImplTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        tldbClient = PowerMockito.mock(TLDBClientRx.class);
        var worldview = PowerMockito.mock(WorldviewClientRx.class);
        PowerMockito.when(worldview.tldb()).thenReturn(tldbClient);

        contextSpy = Mockito.spy(dnpContext);
        PowerMockito.when(contextSpy.worldview()).thenReturn(worldview);
    }

    @Test
    public void testBasicCacheOperations() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBasicCacheOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(2));
                            JsonObject firstValues = firstCacheSnapshot.getJsonObject("values");
                            assertThat(firstValues.getString("hello-world:v1"), is("abc"));
                            assertThat(firstValues.getString("good-morning:v1"), is("xyz"));

                            // Check second snapshot of cache with one value removed
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(1));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v1"), is("abc"));
                            assertThat(secondValues.getString("good-morning:v1"), is(emptyOrNullString()));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
        RemoveFromCacheRepo.removeCache(cacheName);
    }

    @Test
    public void testBatchCacheOperations() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBatchCacheOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(3));
                            JsonObject firstValues = firstCacheSnapshot.getJsonObject("values");
                            assertThat(firstValues.getString("hello-world:v1"), is("abc"));
                            assertThat(firstValues.getString("good-morning:v1"), is("xyz"));
                            assertThat(firstValues.getString("goodbye:v1"), is("zyx"));

                            // Check second snapshot of cache with values removed
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(1));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v1"), is("abc"));
                            assertThat(secondValues.getString("good-morning:v1"), is(emptyOrNullString()));
                            assertThat(secondValues.getString("goodbye:v1"), is(emptyOrNullString()));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
        RemoveFromCacheRepo.removeCache(cacheName);
    }

    @Test
    public void testCreateCacheWithParameters() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithParameters";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"), is("v1"));

                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(0));
                            assertNull(secondCacheSnapshot.getString("values"));

                            JsonObject thirdCacheSnapshot = json.getJsonObject("third");
                            assertThat(thirdCacheSnapshot.getInteger("size"), is(1));
                            assertThat(thirdCacheSnapshot.getString("values"), is("v3"));

                            JsonObject fourthCacheSnapshot = json.getJsonObject("fourth");
                            assertThat(fourthCacheSnapshot.getInteger("size"), is(1));
                            assertNull(fourthCacheSnapshot.getString("values"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
        RemoveFromCacheRepo.removeCache(cacheName);
    }

    @Test
    public void testCreateCacheWithLoadFunction() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithLoadFunction";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            // Check first snapshot of cache with multiple values populated
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"),
                                    is("1 hello-world:v1 Do Some Expensive operation"));

                            // Check second snapshot of cache
                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(3));
                            JsonObject secondValues = secondCacheSnapshot.getJsonObject("values");
                            assertThat(secondValues.getString("hello-world:v2"),
                                    is("1 hello-world:v2 Do Some Expensive operation"));
                            assertThat(secondValues.getInteger("1"), is(2));
                            JsonObject expectedObject = new JsonObject().put("id", 4);
                            assertEquals(secondValues.getJsonObject("abc"), expectedObject);
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
        RemoveFromCacheRepo.removeCache(cacheName);
    }

    @Test
    public void testCreateCacheWithLoadFunctionAndParameters() {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCreateCacheWithLoadFunctionAndParameters";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            JsonObject firstCacheSnapshot = json.getJsonObject("first");
                            assertThat(firstCacheSnapshot.getInteger("size"), is(1));
                            assertThat(firstCacheSnapshot.getString("values"),
                                    is("1 hello-world:v1 Do Some Expensive operation"));

                            JsonObject secondCacheSnapshot = json.getJsonObject("second");
                            assertThat(secondCacheSnapshot.getInteger("size"), is(1));
                            assertThat(secondCacheSnapshot.getString("values"),
                                    is ("1 hello-world:v2 Do Some Expensive operation"));

                            JsonObject thirdCacheSnapshot = json.getJsonObject("third");
                            assertThat(thirdCacheSnapshot.getInteger("size"), is(1));
                            assertThat(thirdCacheSnapshot.getString("values"),
                                    is("1 hello Do Some Expensive operation"));

                            JsonObject fourthCacheSnapshot = json.getJsonObject("fourth");
                            assertThat(fourthCacheSnapshot.getInteger("size"), is(1));
                            assertThat(fourthCacheSnapshot.getString("values"),
                                    is("1 hellov2 Do Some Expensive operation"));

                            JsonObject fifthCacheSnapshot = json.getJsonObject("fifth");
                            assertThat(fifthCacheSnapshot.getInteger("size"), is(2));
                            assertThat(fifthCacheSnapshot.getString("values"), is("v3"));

                            JsonObject sixthCacheSnapshot = json.getJsonObject("sixth");
                            assertThat(sixthCacheSnapshot.getInteger("size"), is(2));
                            assertThat(sixthCacheSnapshot.getString("values"),
                                    is("1 hellov2 Do Some Expensive operation"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
        RemoveFromCacheRepo.removeCache(cacheName);
    }

    @Test
    public void testCacheOperationsWithComplexType() throws Throwable {
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testCacheOperationsWithComplexType";
        JsTestEntity jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext), funcName);

        mockTldbGetOneCall().orElseThrow(ex -> ex);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(json -> {
                            System.out.println("js response: " + json);
                            // Check snapshot of cache
                            JsonObject cacheSnapshot = json.getJsonObject("first");
                            assertThat(cacheSnapshot.getInteger("size"), is(5));

                            JsonObject values = cacheSnapshot.getJsonObject("values");
                            JsonObject differentComplexValue1 = new JsonObject().put("attributes",
                                    new JsonObject().put("messageId", "xyz").put("message", "hi"));
                            JsonObject differentComplexValue2 = new JsonObject().put("attributes",
                                    new JsonObject().put("messageId", "zyx").put("message", "sup"));

                            JsonObject wvReadResult = values.getJsonObject("abc");
                            assertNotNull(wvReadResult);
                            assertThat(wvReadResult.getJsonArray("documents").size(), is(1));
                            assertThat(wvReadResult.getJsonArray("facets").size(), is(1));
                            assertThat(wvReadResult.getString("pagingInfo"), is("pagingInfo"));
                            assertThat(wvReadResult.getInteger("dbTxId"), is(100));

                            assertEquals(differentComplexValue1, values.getJsonObject("def"));
                            assertEquals(differentComplexValue2, values.getJsonObject("10"));
                            assertThat(values.getInteger("ghi"), is(100));
                            assertThat(values.getString("{id: 1}"), is("apt"));
                            assertThat(json.getInteger("endingSize"), is(0));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
        RemoveFromCacheRepo.removeCache(cacheName);
    }

    private Try<Void> mockTldbGetOneCall() {
        return Try.run(() -> {
            // Mock child facet
            String childFacetedName = "childFacetedName";
            long childMatchedDocsCount = 1;

            var wvChildFacet = PowerMockito.mock(com.tracelink.wv.client.result.FacetedResult.FacetedCounter.class);
            PowerMockito.when(wvChildFacet.getFacetedName()).thenReturn(childFacetedName);
            PowerMockito.when(wvChildFacet.getMatchedDocsCount()).thenReturn(childMatchedDocsCount);

            // Mock Facet
            String facetIndexName = "facetIndexName";
            String facetPath = "path";
            long facetMatchedDocsCount = 1;
            long facetChildFacetsCount = 1;

            var wvFacet = PowerMockito.mock(com.tracelink.wv.client.result.FacetedResult.class);
            PowerMockito.when(wvFacet.getIndexName()).thenReturn(facetIndexName);
            PowerMockito.when(wvFacet.getPath()).thenReturn(List.of(facetPath));
            PowerMockito.when(wvFacet.getMatchedDocsCount()).thenReturn(facetMatchedDocsCount);
            PowerMockito.when(wvFacet.getChildFacets()).thenReturn(List.of(wvChildFacet));
            PowerMockito.when(wvFacet.getChildFacetsCount()).thenReturn(facetChildFacetsCount);

            // Mock Metadata
            int metadataDataVersion = 1;
            long metadataDbTxId = 1;
            String metadataIndexTarget = "indexTarget";
            String metadataKey = "key";
            String metadataSchemaId = "schema";
            int metadataSchemaVersion = 1;

            var readResultEntryMetadata = PowerMockito.mock(com.tracelink.wv.common.model.misc.Metadata.class);
            PowerMockito.when(readResultEntryMetadata.getDataVersion()).thenReturn(metadataDataVersion);
            PowerMockito.when(readResultEntryMetadata.getDbTxId()).thenReturn(metadataDbTxId);
            PowerMockito.when(readResultEntryMetadata.getIndexTarget()).thenReturn(metadataIndexTarget);
            PowerMockito.when(readResultEntryMetadata.getKey()).thenReturn(metadataKey);
            PowerMockito.when(readResultEntryMetadata.getSchemaId()).thenReturn(metadataSchemaId);
            PowerMockito.when(readResultEntryMetadata.getSchemaVersion()).thenReturn(metadataSchemaVersion);

            // Mock Read Result Entry
            String readResultEntryPrimaryKey = "primaryKey";
            String readResultEntryPayload = "payload";

            var wvReadResultEntry = PowerMockito.mock(com.tracelink.wv.client.result.ReadResultEntry.class);
            PowerMockito.when(wvReadResultEntry.primaryKey()).thenReturn(Optional.of(readResultEntryPrimaryKey));
            PowerMockito.when(wvReadResultEntry.getPayload()).thenReturn(Optional.of(readResultEntryPayload));
            PowerMockito.when(wvReadResultEntry.getMetadata()).thenReturn(Optional.of(readResultEntryMetadata));

            // Mock Read Result
            final String message = "xyz";
            long dbTxId = 100;
            String pagingInfo = "pagingInfo";

            var wvReadResult = PowerMockito.mock(com.tracelink.wv.client.result.ReadResult.class);
            PowerMockito.when(wvReadResult.getDbTxId()).thenReturn(dbTxId);
            PowerMockito.when(wvReadResult.getPagingInfo()).thenReturn(pagingInfo);
            PowerMockito.when(wvReadResult.getFacets()).thenReturn(List.of(wvFacet));
            PowerMockito.when(wvReadResult.getDocuments()).thenReturn(List.of(wvReadResultEntry));

            WorldviewReadResultImpl result = new WorldviewReadResultImpl(wvReadResult);

            PowerMockito.when(tldbClient.getOne(anyString(), any())).thenAnswer(inv -> {
                String value = inv.getArgument(0);
                assertThat(value, is(message));
                return Single.just(result);
            });
        });
    }

    private Single<String> asyncExecute(HelloRequest request, JsTestEntity jsTestEntity) {
        String event = Json.encode(request).orElse("");
        return jsTestEntity.asyncExecute(event);
    }
}