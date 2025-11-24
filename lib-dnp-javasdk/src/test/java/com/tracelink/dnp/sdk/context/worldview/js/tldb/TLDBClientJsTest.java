package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.LogicalOperator;
import com.tracelink.dnp.api.context.worldview.tldb.query.Query;
import com.tracelink.dnp.api.context.worldview.tldb.query.Term;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteOptions;
import com.tracelink.dnp.api.context.worldview.tldb.result.DeleteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.Facet;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResultEntry;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.tldb.result.WriteResultEntry;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewBatchWriteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewDeleteResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewReadResultImpl;
import com.tracelink.dnp.sdk.context.worldview.result.WorldviewWriteResultImpl;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.wv.client.result.WorldviewBatchWriteResult;
import io.reactivex.Single;
import org.graalvm.polyglot.HostAccess;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;

@SuppressWarnings("unchecked")
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class TLDBClientJsTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/worldview/tldb/tldbClientTest.js";

    @Spy
    private DnpContextRx contextSpy;

    private TLDBClientRx tldbClient;
    private JsTestEntity jsEntity;

    public TLDBClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        var worldview = PowerMockito.mock(WorldviewClientRx.class);

        tldbClient = PowerMockito.mock(TLDBClientRx.class);
        PowerMockito.when(worldview.tldb()).thenReturn(tldbClient);

        contextSpy = Mockito.spy(dnpContext);

        PowerMockito.when(contextSpy.worldview()).thenReturn(worldview);

        jsEntity = createEntity(new DnpContextJs(contextSpy, moduleContext));
    }

    @Test
    public void testTLDBGetOne() {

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

        var readResultEntryMetadata = PowerMockito.mock(com.tracelink.wv.utils.common.model.misc.Metadata.class);
        PowerMockito.when(readResultEntryMetadata.getDataVersion()).thenReturn(metadataDataVersion);
        PowerMockito.when(readResultEntryMetadata.getDbTxId()).thenReturn(metadataDbTxId);
        PowerMockito.when(readResultEntryMetadata.getIndexTarget()).thenReturn(metadataIndexTarget);
        PowerMockito.when(readResultEntryMetadata.getKey()).thenReturn(metadataKey);
        PowerMockito.when(readResultEntryMetadata.getSchemaId()).thenReturn(metadataSchemaId);
        PowerMockito.when(readResultEntryMetadata.getSchemaVersion()).thenReturn(metadataSchemaVersion);

        // Mock Read Result Entry
        String readResultEntryPrimaryKey = "primaryKey";
        String readResultEntryPayload = "{\"id\":\"12345-67890\",\"data\":{\"index\":1,\"isValid\":true,\"name\":\"testTLDBGetOne\"}}";

        var wvReadResultEntry = PowerMockito.mock(com.tracelink.wv.client.result.ReadResultEntry.class);
        PowerMockito.when(wvReadResultEntry.primaryKey()).thenReturn(Optional.of(readResultEntryPrimaryKey));
        PowerMockito.when(wvReadResultEntry.getPayload()).thenReturn(Optional.of(readResultEntryPayload));
        PowerMockito.when(wvReadResultEntry.getMetadata()).thenReturn(Optional.of(readResultEntryMetadata));

        // Mock Read Result
        final String message = "getOne";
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

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long actualDbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(dbTxId, actualDbTxId);

                    String actualPagingInfo = response.get("pagingInfo").toString();
                    assertEquals(pagingInfo, actualPagingInfo);

                    // Assert facets
                    List<Map<String, Object>> actualFacets = (List<Map<String, Object>>) response.get("facets");
                    assertEquals(1, actualFacets.size());
                    Map<String, Object> actualFacet = actualFacets.get(0);
                    assertEquals(facetIndexName, actualFacet.get("indexName"));

                    List<String> actualPath = (List<String>) actualFacet.get("path");
                    assertEquals(facetPath, actualPath.get(0));

                    assertEquals(facetMatchedDocsCount, Long.parseLong(actualFacet.get("matchedDocsCount").toString()));
                    assertEquals(facetChildFacetsCount, Long.parseLong(actualFacet.get("childFacetsCount").toString()));

                    List<Map<String, Object>> actualChildFacets = (List<Map<String, Object>>) actualFacet.get(
                            "childFacets");
                    assertEquals(1, actualChildFacets.size());

                    Map<String, Object> actualChildFacet = actualChildFacets.get(0);

                    assertEquals(childFacetedName, actualChildFacet.get("facetedName").toString());
                    assertEquals(childMatchedDocsCount,
                            Long.parseLong(actualChildFacet.get("matchedDocsCount").toString()));

                    // Assert documents
                    List<Map<String, Object>> actualDocuments = (List<Map<String, Object>>) response.get("documents");
                    assertEquals(1, actualDocuments.size());
                    Map<String, Object> actualDocument = actualDocuments.get(0);

                    JsonObject payload = JsonObject.of((Map<String, Object>) actualDocument.get("payload"));
                    JsonObject expectedPayload = JsonObject.fromJson(readResultEntryPayload).get();
                    assertEquals(expectedPayload, payload);
                    assertEquals(readResultEntryPrimaryKey, actualDocument.get("primaryKey").toString());

                    Map<String, Object> actualDocumentMetadata = (Map<String, Object>) actualDocument.get("metadata");

                    assertEquals(metadataSchemaVersion,
                            Long.parseLong(actualDocumentMetadata.get("schemaVersion").toString()));
                    assertEquals(metadataDataVersion,
                            Integer.parseInt(actualDocumentMetadata.get("dataVersion").toString()));

                    assertEquals(metadataSchemaId, actualDocumentMetadata.get("schemaId").toString());
                    assertEquals(metadataDbTxId, Long.parseLong(actualDocumentMetadata.get("dbTxId").toString()));
                    assertEquals(metadataIndexTarget, actualDocumentMetadata.get("indexTarget").toString());
                    assertEquals(metadataKey, actualDocumentMetadata.get("primaryKey").toString());

                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(16)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("getOneResult.dbTxId = " + dbTxId));
        assertThat(msgCaptor.getAllValues().get(1), is("getOneResult.pagingInfo = " + pagingInfo));

        // Assert facets in js
        assertThat(msgCaptor.getAllValues().get(2), is("getOneResult.facets[0].indexName = " + facetIndexName));
        assertThat(msgCaptor.getAllValues().get(3), is("getOneResult.facets[0].path[0] = " + facetPath));
        assertThat(msgCaptor.getAllValues().get(4),
                is("getOneResult.facets[0].matchedDocsCount = " + facetMatchedDocsCount));
        assertThat(msgCaptor.getAllValues().get(5),
                is("getOneResult.facets[0].childFacetsCount = " + facetChildFacetsCount));

        assertThat(msgCaptor.getAllValues().get(6),
                is("getOneResult.facets[0].childFacets[0].facetedName = " + childFacetedName));
        assertThat(msgCaptor.getAllValues().get(7),
                is("getOneResult.facets[0].childFacets[0].matchedDocsCount = " + childMatchedDocsCount));

        // Assert documents in js
        assertThat(msgCaptor.getAllValues().get(8),
                is("getOneResult.documents[0].payload = " + readResultEntryPayload));
        assertThat(msgCaptor.getAllValues().get(9),
                is("getOneResult.documents[0].primaryKey = " + readResultEntryPrimaryKey));

        assertThat(msgCaptor.getAllValues().get(10),
                is("getOneResult.documents[0].metadata.schemaVersion = " + metadataSchemaVersion));
        assertThat(msgCaptor.getAllValues().get(11),
                is("getOneResult.documents[0].metadata.dataVersion = " + metadataDataVersion));
        assertThat(msgCaptor.getAllValues().get(12),
                is("getOneResult.documents[0].metadata.schemaId = " + metadataSchemaId));
        assertThat(msgCaptor.getAllValues().get(13),
                is("getOneResult.documents[0].metadata.dbTxId = " + metadataDbTxId));
        assertThat(msgCaptor.getAllValues().get(14),
                is("getOneResult.documents[0].metadata.indexTarget = " + metadataIndexTarget));
        assertThat(msgCaptor.getAllValues().get(15),
                is("getOneResult.documents[0].metadata.primaryKey = " + metadataKey));

    }

    @Test
    public void testTLDBGetOneLatest() {
        final String message = "getOneLatest";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.getOneLatest(anyString(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBGetMany() {
        long dbTxId = 100L;

        final String message = "getMany";

        MockTLDBReadResult tldbReadResult = new MockTLDBReadResult();
        tldbReadResult.dbTxId = dbTxId;

        PowerMockito.when(tldbClient.getMany(any(), any())).thenAnswer(inv -> {
            List<String> values = inv.getArgument(0);
            assertEquals(1, values.size());
            assertThat(values.get(0), is(message));

            ReadContext readContext = inv.getArgument(1);
            assertTrue(readContext.isKeyOnly());
            assertEquals(1, readContext.getResultFields().size());
            assertTrue(readContext.getResultFields().contains("resultField1"));

            return Single.just(tldbReadResult);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long actualDbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(dbTxId, actualDbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBGetManyLatest() {
        long dbTxId = 100L;

        final String message = "getManyLatest";

        MockTLDBReadResult tldbReadResult = new MockTLDBReadResult();
        tldbReadResult.dbTxId = dbTxId;

        PowerMockito.when(tldbClient.getManyLatest(any(), any())).thenAnswer(inv -> {
            List<String> values = inv.getArgument(0);
            assertEquals(1, values.size());
            assertThat(values.get(0), is(message));

            ReadContext readContext = inv.getArgument(1);
            assertTrue(readContext.isKeyOnly());
            assertEquals(1, readContext.getResultFields().size());
            assertTrue(readContext.getResultFields().contains("resultField1"));

            return Single.just(tldbReadResult);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long actualDbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(dbTxId, actualDbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBGetManyNullContext() {
        final String message = "getManyNullContext";

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnError(ex -> contextLogger.error("getManyNullContext error", ex))
                .doOnError(ex -> complete.set(true))
                .test()
                .awaitCount(1)
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().equals("Read context cannot be null or undefined"));
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBScan() {
        final String message = "scan";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.scan(anyString(), anyInt(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBScanLatest() {
        final String message = "scanLatest";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.scanLatest(anyString(), anyInt(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBQuery() {
        final String message = "query";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.query(any(), any())).thenAnswer(inv -> {
            Query tldbQuery = inv.getArgument(0);
            assertEquals(50, tldbQuery.getMaximumResults());
            assertEquals(Query.KeyFormat.PRIMARY_KEY, tldbQuery.getKeyFormat());
            assertEquals("pagingInfo", tldbQuery.getPagingInfo());

            // Assert Predicate
            var predicates = tldbQuery.getPredicates();
            assertEquals(1, predicates.size());
            var predicate = predicates.get(0);
            assertEquals(LogicalOperator.AND, predicate.getLogicalOperator());

            // Assert Clauses
            var clauses = predicate.getClauses();
            assertEquals(1, clauses.size());
            var clause = clauses.get(0);
            assertTrue(clause instanceof Term);
            var term = (Term) clause;
            assertEquals(ComparisonOperator.EQ, term.getComparisonOperator());
            assertEquals("schemaId", term.getSchemaId());
            assertEquals("attributeName", term.getAttributeName());

            assertEquals(1, term.getConstants().length);
            assertEquals("constant", term.getConstants()[0]);

            // Assert FtsInfo
            assertNotNull(term.getFtsInfo());
            assertEquals(1, term.getFtsInfo().getPageIndex());
            assertEquals("value", term.getFtsInfo().getValue());
            assertEquals(1, term.getFtsInfo().getSortFieldMap().size());

            assertTrue(term.getFtsInfo().getSortFieldMap().containsKey("sortField"));
            assertTrue(term.getFtsInfo().getSortFieldMap().get("sortField"));

            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }
    @Test
    public void testTLDBQueryAfterTransaction() {
        final String message = "queryAfterTransaction";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.queryAfterTransaction(any(), anyLong(), any())).thenAnswer(inv -> {
            Query tldbQuery = inv.getArgument(0);
            assertEquals(50, tldbQuery.getMaximumResults());
            assertEquals(Query.KeyFormat.PRIMARY_KEY, tldbQuery.getKeyFormat());
            assertEquals("pagingInfo", tldbQuery.getPagingInfo());

            // Assert Predicate
            var predicates = tldbQuery.getPredicates();
            assertEquals(1, predicates.size());
            var predicate = predicates.get(0);
            assertEquals(LogicalOperator.AND, predicate.getLogicalOperator());

            // Assert Clauses
            var clauses = predicate.getClauses();
            assertEquals(1, clauses.size());
            var clause = clauses.get(0);
            assertTrue(clause instanceof Term);
            var term = (Term) clause;
            assertEquals(ComparisonOperator.EQ, term.getComparisonOperator());
            assertEquals("schemaId", term.getSchemaId());
            assertEquals("attributeName", term.getAttributeName());

            assertEquals(1, term.getConstants().length);
            assertEquals("constant", term.getConstants()[0]);

            // Assert FtsInfo
            assertNotNull(term.getFtsInfo());
            assertEquals(1, term.getFtsInfo().getPageIndex());
            assertEquals("value", term.getFtsInfo().getValue());
            assertEquals(1, term.getFtsInfo().getSortFieldMap().size());

            assertTrue(term.getFtsInfo().getSortFieldMap().containsKey("sortField"));
            assertTrue(term.getFtsInfo().getSortFieldMap().get("sortField"));

            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertTrue(result.dbTxId >= dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBQueryLatest() {
        final String message = "queryLatest";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.queryLatest(any(), any())).thenAnswer(inv -> {
            Query tldbQuery = inv.getArgument(0);
            assertEquals(50, tldbQuery.getMaximumResults());
            assertEquals(Query.KeyFormat.PRIMARY_KEY, tldbQuery.getKeyFormat());
            assertEquals("pagingInfo", tldbQuery.getPagingInfo());

            // Assert Predicate
            var predicates = tldbQuery.getPredicates();
            assertEquals(1, predicates.size());
            var predicate = predicates.get(0);
            assertEquals(LogicalOperator.OR, predicate.getLogicalOperator());

            // Assert Clauses
            var clauses = predicate.getClauses();
            assertEquals(1, clauses.size());
            var clause = clauses.get(0);
            assertTrue(clause instanceof Term);
            var term = (Term) clause;
            assertEquals(ComparisonOperator.GE, term.getComparisonOperator());
            assertEquals("schemaId", term.getSchemaId());
            assertEquals("attributeName", term.getAttributeName());

            assertEquals(1, term.getConstants().length);
            assertEquals("constant", term.getConstants()[0]);

            // Assert FtsInfo
            assertNotNull(term.getFtsInfo());
            assertEquals(1, term.getFtsInfo().getPageIndex());
            assertEquals("value", term.getFtsInfo().getValue());
            assertEquals(1, term.getFtsInfo().getSortFieldMap().size());

            assertTrue(term.getFtsInfo().getSortFieldMap().containsKey("sortField"));
            assertFalse(term.getFtsInfo().getSortFieldMap().get("sortField"));

            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBInsertOne() {

        final String message = "insertOne";

        // Mock Metadata
        int metadataDataVersion = 1;
        long metadataDbTxId = 1;
        String metadataIndexTarget = "indexTarget";
        String metadataKey = "key";
        String metadataSchemaId = "schema";
        int metadataSchemaVersion = 1;

        var resultEntryMetadata = PowerMockito.mock(com.tracelink.wv.utils.common.model.misc.Metadata.class);
        PowerMockito.when(resultEntryMetadata.getDataVersion()).thenReturn(metadataDataVersion);
        PowerMockito.when(resultEntryMetadata.getDbTxId()).thenReturn(metadataDbTxId);
        PowerMockito.when(resultEntryMetadata.getIndexTarget()).thenReturn(metadataIndexTarget);
        PowerMockito.when(resultEntryMetadata.getKey()).thenReturn(metadataKey);
        PowerMockito.when(resultEntryMetadata.getSchemaId()).thenReturn(metadataSchemaId);
        PowerMockito.when(resultEntryMetadata.getSchemaVersion()).thenReturn(metadataSchemaVersion);

        // Mock Write Result Entry
        String writeResultEntryDoc = "doc";
        String writeResultEntryKey = "key";

        var writeResultEntry = PowerMockito.mock(com.tracelink.wv.client.result.WriteResultEntry.class);
        PowerMockito.when(writeResultEntry.getDoc()).thenReturn(writeResultEntryDoc);
        PowerMockito.when(writeResultEntry.getPrimaryKey()).thenReturn(writeResultEntryKey);
        PowerMockito.when(writeResultEntry.getMetadata()).thenReturn(resultEntryMetadata);

        // Mock Write Result
        long dbTxId = 200;
        var writeResult = PowerMockito.mock(com.tracelink.wv.client.result.WriteResult.class);
        PowerMockito.when(writeResult.getDbTxId()).thenReturn(dbTxId);
        PowerMockito.when(writeResult.getDocuments()).thenReturn(List.of(writeResultEntry));

        var result = new WorldviewWriteResultImpl(writeResult);

        PowerMockito.when(tldbClient.insertOne(anyString(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long actualDbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(dbTxId, actualDbTxId);

                    // Assert documents
                    List<Map<String, Object>> actualDocuments = (List<Map<String, Object>>) response.get("documents");
                    assertEquals(1, actualDocuments.size());
                    Map<String, Object> actualDocument = actualDocuments.get(0);

                    assertEquals(writeResultEntryDoc, actualDocument.get("payload").toString());
                    assertEquals(writeResultEntryKey, actualDocument.get("primaryKey").toString());

                    Map<String, Object> actualDocumentMetadata = (Map<String, Object>) actualDocument.get("metadata");

                    assertEquals(metadataSchemaVersion,
                            Long.parseLong(actualDocumentMetadata.get("schemaVersion").toString()));
                    assertEquals(metadataDataVersion,
                            Integer.parseInt(actualDocumentMetadata.get("dataVersion").toString()));

                    assertEquals(metadataSchemaId, actualDocumentMetadata.get("schemaId").toString());
                    assertEquals(metadataDbTxId, Long.parseLong(actualDocumentMetadata.get("dbTxId").toString()));
                    assertEquals(metadataIndexTarget, actualDocumentMetadata.get("indexTarget").toString());
                    assertEquals(metadataKey, actualDocumentMetadata.get("primaryKey").toString());

                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(9)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("result.dbTxId = " + dbTxId));

        // Assert documents in js
        assertThat(msgCaptor.getAllValues().get(1), is("result.documents[0].payload = " + writeResultEntryDoc));
        assertThat(msgCaptor.getAllValues().get(2), is("result.documents[0].primaryKey = " + writeResultEntryKey));

        assertThat(msgCaptor.getAllValues().get(3),
                is("result.documents[0].metadata.schemaVersion = " + metadataSchemaVersion));
        assertThat(msgCaptor.getAllValues().get(4),
                is("result.documents[0].metadata.dataVersion = " + metadataDataVersion));
        assertThat(msgCaptor.getAllValues().get(5), is("result.documents[0].metadata.schemaId = " + metadataSchemaId));
        assertThat(msgCaptor.getAllValues().get(6), is("result.documents[0].metadata.dbTxId = " + metadataDbTxId));
        assertThat(msgCaptor.getAllValues().get(7),
                is("result.documents[0].metadata.indexTarget = " + metadataIndexTarget));
        assertThat(msgCaptor.getAllValues().get(8), is("result.documents[0].metadata.primaryKey = " + metadataKey));
    }

    @Test
    public void testTLDBInsertMany() {
        final String message = "insertMany";
        MockTLDBWriteResult result = new MockTLDBWriteResult();
        result.dbTxId = 200;

        PowerMockito.when(tldbClient.insertMany(any(), any())).thenAnswer(inv -> {
            List<String> values = inv.getArgument(0);
            assertEquals(1, values.size());
            assertThat(values.get(0), is(message));

            WriteContext writeContext = inv.getArgument(1);
            assertTrue(writeContext.isSkipVerChk());
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBSaveOne() {
        final String message = "saveOne";
        MockTLDBWriteResult result = new MockTLDBWriteResult();
        result.dbTxId = 200;

        PowerMockito.when(tldbClient.saveOne(anyString(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBSaveMany() {
        final String message = "saveMany";
        MockTLDBWriteResult result = new MockTLDBWriteResult();
        result.dbTxId = 200;

        PowerMockito.when(tldbClient.saveMany(any(), any())).thenAnswer(inv -> {
            List<String> values = inv.getArgument(0);
            assertEquals(1, values.size());
            assertThat(values.get(0), is(message));

            WriteContext writeContext = inv.getArgument(1);
            assertTrue(writeContext.isSkipVerChk());
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBDeleteOne() {
        final String message = "deleteOne";

        long dbTxId = 200;
        String key = "key";

        var deleteResult = PowerMockito.mock(com.tracelink.wv.client.result.DeleteResult.class);
        PowerMockito.when(deleteResult.getDbTxId()).thenReturn(dbTxId);
        PowerMockito.when(deleteResult.getKeys()).thenReturn(List.of(key));

        var result = new WorldviewDeleteResultImpl(deleteResult);

        PowerMockito.when(tldbClient.deleteOne(anyString(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long actualDbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(dbTxId, actualDbTxId);

                    List<String> actualKeys = (List<String>) response.get("keys");
                    assertEquals(1, actualKeys.size());
                    assertEquals(key, actualKeys.get(0));

                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());

        assertThat(msgCaptor.getAllValues().get(0), is("result.dbTxId = " + dbTxId));
        assertThat(msgCaptor.getAllValues().get(1), is("result.documents[0].keys[0] = " + key));
    }

    @Test
    public void testTLDBDeleteMany() {
        final String message = "deleteMany";
        MockTLDBWriteResult result = new MockTLDBWriteResult();
        result.dbTxId = 200;

        PowerMockito.when(tldbClient.deleteMany(any(), any())).thenAnswer(inv -> {
            List<String> values = inv.getArgument(0);
            assertEquals(1, values.size());
            assertThat(values.get(0), is(message));

            WriteContext writeContext = inv.getArgument(1);
            assertFalse(writeContext.isSkipVerChk());
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBBatchWrite() throws DnpException {
        final String message = "batchWrite";

        var writeBatch = PowerMockito.mock(com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch.class);

        PowerMockito.when(writeBatch.create(anyString())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("createJson", json);

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.create(anyList())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("createJson", list.get(0));

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.create(anyString(), any())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("createJson", json);

            WriteOptions writeOptions = inv.getArgument(1);
            assertTrue(writeOptions.isCreateIfNotExist());
            assertFalse(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.create(anyList(), any())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("createJson", list.get(0));

            WriteOptions writeOptions = inv.getArgument(1);
            assertFalse(writeOptions.isCreateIfNotExist());
            assertTrue(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.update(anyString())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("updateJson", json);

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.update(anyList())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("updateJson", list.get(0));

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.update(anyString(), any())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("updateJson", json);

            WriteOptions writeOptions = inv.getArgument(1);
            assertTrue(writeOptions.isCreateIfNotExist());
            assertFalse(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.update(anyList(), any())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("updateJson", list.get(0));

            WriteOptions writeOptions = inv.getArgument(1);
            assertFalse(writeOptions.isCreateIfNotExist());
            assertTrue(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.save(anyString())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("saveJson", json);

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.save(anyList())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("saveJson", list.get(0));

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.save(anyString(), any())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("saveJson", json);

            WriteOptions writeOptions = inv.getArgument(1);
            assertTrue(writeOptions.isCreateIfNotExist());
            assertFalse(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.save(anyList(), any())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("saveJson", list.get(0));

            WriteOptions writeOptions = inv.getArgument(1);
            assertFalse(writeOptions.isCreateIfNotExist());
            assertTrue(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.delete(anyString())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("deleteJson", json);

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.delete(anyList())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("deleteJson", list.get(0));

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.delete(anyString(), any())).thenAnswer(inv -> {
            String json = inv.getArgument(0);
            assertEquals("deleteJson", json);

            WriteOptions writeOptions = inv.getArgument(1);
            assertTrue(writeOptions.isCreateIfNotExist());
            assertFalse(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(writeBatch.delete(anyList(), any())).thenAnswer(inv -> {
            List<String> list = inv.getArgument(0);
            assertEquals(1, list.size());
            assertEquals("deleteJson", list.get(0));

            WriteOptions writeOptions = inv.getArgument(1);
            assertFalse(writeOptions.isCreateIfNotExist());
            assertTrue(writeOptions.isSkipVerChk());

            return Try.success(writeBatch);
        });

        PowerMockito.when(tldbClient.createWriteBatch()).thenReturn(writeBatch);

        // Mock Metadata
        int metadataDataVersion = 1;
        long metadataDbTxId = 1;
        String metadataIndexTarget = "indexTarget";
        String metadataKey = "key";
        String metadataSchemaId = "schema";
        int metadataSchemaVersion = 1;

        var resultEntryMetadata = PowerMockito.mock(com.tracelink.wv.utils.common.model.misc.Metadata.class);
        PowerMockito.when(resultEntryMetadata.getDataVersion()).thenReturn(metadataDataVersion);
        PowerMockito.when(resultEntryMetadata.getDbTxId()).thenReturn(metadataDbTxId);
        PowerMockito.when(resultEntryMetadata.getIndexTarget()).thenReturn(metadataIndexTarget);
        PowerMockito.when(resultEntryMetadata.getKey()).thenReturn(metadataKey);
        PowerMockito.when(resultEntryMetadata.getSchemaId()).thenReturn(metadataSchemaId);
        PowerMockito.when(resultEntryMetadata.getSchemaVersion()).thenReturn(metadataSchemaVersion);

        // Mock Write Result Entry
        String writeResultEntryDoc = "doc";
        String writeResultEntryKey = "key";

        var writeResultEntry = PowerMockito.mock(com.tracelink.wv.client.result.WriteResultEntry.class);
        PowerMockito.when(writeResultEntry.getDoc()).thenReturn(writeResultEntryDoc);
        PowerMockito.when(writeResultEntry.getPrimaryKey()).thenReturn(writeResultEntryKey);
        PowerMockito.when(writeResultEntry.getMetadata()).thenReturn(resultEntryMetadata);

        // Mock Batch Write Result
        long dbTxId = 200;
        String batchWriteDeletedKey = "delete";

        var batchWriteResult = PowerMockito.mock(WorldviewBatchWriteResult.class);
        PowerMockito.when(batchWriteResult.getDbTxId()).thenReturn(dbTxId);
        PowerMockito.when(batchWriteResult.getDeletedKeys()).thenReturn(List.of(batchWriteDeletedKey));
        PowerMockito.when(batchWriteResult.getDocuments()).thenReturn(List.of(writeResultEntry));

        var result = new WorldviewBatchWriteResultImpl(batchWriteResult);

        PowerMockito.when(tldbClient.batchWrite(any(), any())).thenAnswer(inv -> {
            WriteBatch batch = inv.getArgument(0);
            assertNotNull(batch);

            WriteContext writeContext = inv.getArgument(1);
            assertTrue(writeContext.isSkipVerChk());
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long actualDbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(dbTxId, actualDbTxId);

                    List<String> actualDeletedKeys = (List<String>) response.get("deletedPrimaryKeys");
                    assertEquals(1, actualDeletedKeys.size());
                    assertEquals(batchWriteDeletedKey, actualDeletedKeys.get(0));

                    // Assert documents
                    List<Map<String, Object>> actualDocuments = (List<Map<String, Object>>) response.get("documents");
                    assertEquals(1, actualDocuments.size());
                    Map<String, Object> actualDocument = actualDocuments.get(0);

                    assertEquals(writeResultEntryDoc, actualDocument.get("payload").toString());
                    assertEquals(writeResultEntryKey, actualDocument.get("primaryKey").toString());

                    Map<String, Object> actualDocumentMetadata = (Map<String, Object>) actualDocument.get("metadata");

                    assertEquals(metadataSchemaVersion,
                            Long.parseLong(actualDocumentMetadata.get("schemaVersion").toString()));
                    assertEquals(metadataDataVersion,
                            Integer.parseInt(actualDocumentMetadata.get("dataVersion").toString()));

                    assertEquals(metadataSchemaId, actualDocumentMetadata.get("schemaId").toString());
                    assertEquals(metadataDbTxId, Long.parseLong(actualDocumentMetadata.get("dbTxId").toString()));
                    assertEquals(metadataIndexTarget, actualDocumentMetadata.get("indexTarget").toString());
                    assertEquals(metadataKey, actualDocumentMetadata.get("primaryKey").toString());

                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(10)).info(msgCaptor.capture());

        assertThat(msgCaptor.getAllValues().get(0), is("result.dbTxId = " + dbTxId));
        assertThat(msgCaptor.getAllValues().get(1), is("result.deletedPrimaryKeys[0] = " + batchWriteDeletedKey));

        // Assert documents in js
        assertThat(msgCaptor.getAllValues().get(2), is("result.documents[0].payload = " + writeResultEntryDoc));
        assertThat(msgCaptor.getAllValues().get(3), is("result.documents[0].primaryKey = " + writeResultEntryKey));

        assertThat(msgCaptor.getAllValues().get(4),
                is("result.documents[0].metadata.schemaVersion = " + metadataSchemaVersion));
        assertThat(msgCaptor.getAllValues().get(5),
                is("result.documents[0].metadata.dataVersion = " + metadataDataVersion));
        assertThat(msgCaptor.getAllValues().get(6), is("result.documents[0].metadata.schemaId = " + metadataSchemaId));
        assertThat(msgCaptor.getAllValues().get(7), is("result.documents[0].metadata.dbTxId = " + metadataDbTxId));
        assertThat(msgCaptor.getAllValues().get(8),
                is("result.documents[0].metadata.indexTarget = " + metadataIndexTarget));
        assertThat(msgCaptor.getAllValues().get(9), is("result.documents[0].metadata.primaryKey = " + metadataKey));
    }

    @Test
    public void testTLDBgetById() {
        final String message = "getById";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.schemaIds = new HashSet<String>();
        result.schemaIds.add("schemaId1");
        result.schemaIds.add("schemaId2");
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.getById(anyString(), anySet(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    assertEquals(2, result.schemaIds.size());
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBgetByIdAfterTransaction() {
        final String message = "getByIdAfterTransaction";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.schemaIds = new HashSet<String>();
        result.schemaIds.add("schemaId1");
        result.schemaIds.add("schemaId2");
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.getByIdAfterTransaction(anyString(), anySet(), anyLong(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    assertEquals(2, result.schemaIds.size());
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBgetByIdLatest() {
        final String message = "getByIdLatest";
        MockTLDBReadResult result = new MockTLDBReadResult();
        result.schemaIds = new HashSet<String>();
        result.schemaIds.add("schemaId1");
        result.schemaIds.add("schemaId2");
        result.dbTxId = 100;

        PowerMockito.when(tldbClient.getByIdLatest(anyString(), anySet(), any())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    assertEquals(2, result.schemaIds.size());
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    @Test
    public void testTLDBInsertOneOverload() {

        final String message = "insertOneOverload";

        // Mock Metadata
        int metadataDataVersion = 1;
        long metadataDbTxId = 1;
        String metadataIndexTarget = "indexTarget";
        String metadataKey = "key";
        String metadataSchemaId = "schema";
        int metadataSchemaVersion = 1;

        var resultEntryMetadata = PowerMockito.mock(com.tracelink.wv.utils.common.model.misc.Metadata.class);
        PowerMockito.when(resultEntryMetadata.getDataVersion()).thenReturn(metadataDataVersion);
        PowerMockito.when(resultEntryMetadata.getDbTxId()).thenReturn(metadataDbTxId);
        PowerMockito.when(resultEntryMetadata.getIndexTarget()).thenReturn(metadataIndexTarget);
        PowerMockito.when(resultEntryMetadata.getKey()).thenReturn(metadataKey);
        PowerMockito.when(resultEntryMetadata.getSchemaId()).thenReturn(metadataSchemaId);
        PowerMockito.when(resultEntryMetadata.getSchemaVersion()).thenReturn(metadataSchemaVersion);

        // Mock Write Result Entry
        String writeResultEntryDoc = "doc";
        String writeResultEntryKey = "key";

        var writeResultEntry = PowerMockito.mock(com.tracelink.wv.client.result.WriteResultEntry.class);
        PowerMockito.when(writeResultEntry.getDoc()).thenReturn(writeResultEntryDoc);
        PowerMockito.when(writeResultEntry.getPrimaryKey()).thenReturn(writeResultEntryKey);
        PowerMockito.when(writeResultEntry.getMetadata()).thenReturn(resultEntryMetadata);

        // Mock Write Result
        long dbTxId = 200;
        var writeResult = PowerMockito.mock(com.tracelink.wv.client.result.WriteResult.class);
        PowerMockito.when(writeResult.getDbTxId()).thenReturn(dbTxId);
        PowerMockito.when(writeResult.getDocuments()).thenReturn(List.of(writeResultEntry));

        var result = new WorldviewWriteResultImpl(writeResult);

        PowerMockito.when(tldbClient.insertOne(anyString(), any(), anyBoolean())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long actualDbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(dbTxId, actualDbTxId);

                    // Assert documents
                    List<Map<String, Object>> actualDocuments = (List<Map<String, Object>>) response.get("documents");
                    assertEquals(1, actualDocuments.size());
                    Map<String, Object> actualDocument = actualDocuments.get(0);

                    assertEquals(writeResultEntryDoc, actualDocument.get("payload").toString());
                    assertEquals(writeResultEntryKey, actualDocument.get("primaryKey").toString());

                    Map<String, Object> actualDocumentMetadata = (Map<String, Object>) actualDocument.get("metadata");

                    assertEquals(metadataSchemaVersion,
                            Long.parseLong(actualDocumentMetadata.get("schemaVersion").toString()));
                    assertEquals(metadataDataVersion,
                            Integer.parseInt(actualDocumentMetadata.get("dataVersion").toString()));

                    assertEquals(metadataSchemaId, actualDocumentMetadata.get("schemaId").toString());
                    assertEquals(metadataDbTxId, Long.parseLong(actualDocumentMetadata.get("dbTxId").toString()));
                    assertEquals(metadataIndexTarget, actualDocumentMetadata.get("indexTarget").toString());
                    assertEquals(metadataKey, actualDocumentMetadata.get("primaryKey").toString());

                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(9)).info(msgCaptor.capture());
        assertThat(msgCaptor.getAllValues().get(0), is("result.dbTxId = " + dbTxId));

        // Assert documents in js
        assertThat(msgCaptor.getAllValues().get(1), is("result.documents[0].payload = " + writeResultEntryDoc));
        assertThat(msgCaptor.getAllValues().get(2), is("result.documents[0].primaryKey = " + writeResultEntryKey));

        assertThat(msgCaptor.getAllValues().get(3),
                is("result.documents[0].metadata.schemaVersion = " + metadataSchemaVersion));
        assertThat(msgCaptor.getAllValues().get(4),
                is("result.documents[0].metadata.dataVersion = " + metadataDataVersion));
        assertThat(msgCaptor.getAllValues().get(5), is("result.documents[0].metadata.schemaId = " + metadataSchemaId));
        assertThat(msgCaptor.getAllValues().get(6), is("result.documents[0].metadata.dbTxId = " + metadataDbTxId));
        assertThat(msgCaptor.getAllValues().get(7),
                is("result.documents[0].metadata.indexTarget = " + metadataIndexTarget));
        assertThat(msgCaptor.getAllValues().get(8), is("result.documents[0].metadata.primaryKey = " + metadataKey));
    }

    @Test
    public void testTLDBSaveOneOverload() {
        final String message = "saveOneOverload";
        MockTLDBWriteResult result = new MockTLDBWriteResult();
        result.dbTxId = 200;

        PowerMockito.when(tldbClient.saveOne(anyString(), any(), anyBoolean())).thenAnswer(inv -> {
            String value = inv.getArgument(0);
            assertThat(value, is(message));
            return Single.just(result);
        });

        HelloRequest request = new HelloRequest(message);
        AtomicBoolean complete = new AtomicBoolean(false);

        asyncExecute(request)
                .doOnSuccess(data -> {
                    assertThat(data, is(not(emptyOrNullString())));

                    Map<String, Object> response =
                            Json.decodeValue(data, TypeReferences.MAP_STRING_OBJECT).orElse(Maps.newHashMap());

                    long dbTxId = Long.parseLong(response.get("dbTxId").toString());
                    assertEquals(result.dbTxId, dbTxId);
                    complete.set(true);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
        assertThat(complete.get(), is(true));
    }

    private Single<String> asyncExecute(HelloRequest request) {
        String event = Json.encode(request).orElse("");
        return jsEntity.asyncExecute(event);
    }

    static class MockTLDBReadResult implements ReadResult {
        List<ReadResultEntry> documents = new ArrayList<>();
        List<Facet> facets = new ArrayList<>();
        String pagingInfo;
        long dbTxId;
        Set<String> schemaIds;

        @Override
        public List<ReadResultEntry> documents() {
            return documents;
        }

        @Override
        public List<Facet> facets() {
            return facets;
        }

        @Override
        public String pagingInfo() {
            return pagingInfo;
        }

        @Override
        @HostAccess.Export
        public long getDbTxId() {
            return dbTxId;
        }

        @HostAccess.Export
        public Set<String> getSchemaIds() {
            return schemaIds;
        }
    }

    static class MockTLDBWriteResult implements WriteResult {
        List<WriteResultEntry> documents = new ArrayList<>();
        long dbTxId;

        @Override
        public List<WriteResultEntry> documents() {
            return documents;
        }

        @Override
        public long getDbTxId() {
            return dbTxId;
        }
    }

    static class MockTLDBDeleteResult implements DeleteResult {
        long dbTxId;
        List<String> keys = new ArrayList<>();

        @Override
        public List<String> keys() {
            return keys;
        }

        @Override
        public long getDbTxId() {
            return dbTxId;
        }
    }
}
