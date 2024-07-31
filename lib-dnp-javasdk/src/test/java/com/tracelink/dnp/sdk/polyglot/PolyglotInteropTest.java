package com.tracelink.dnp.sdk.polyglot;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.google.common.base.Stopwatch;
import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.product_track.canonicalsomshipmentv2.PRODUCTTRACKCanonicalSomShipmentV2;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.SerializationUtils;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import org.graalvm.polyglot.proxy.ProxyObject;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.io.IOException;
import java.io.Serializable;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class PolyglotInteropTest extends PolyglotTestBase {

    private static final String FILENAME = "interop-tests.js";

    public PolyglotInteropTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/interop"));
    }

    @Test
    public void testListAccess() throws IOException {
        String func = "testListAccess";
        List<TestJavaScriptNativeEventDataDoc> list = IntStream.range(0, 6)
                .mapToObj(i -> new TestJavaScriptNativeEventDataDoc(i, "list" + i))
                .collect(Collectors.toList());

        runTest(func,
                ctx -> Pair.of(new TestListContext(ctx, logger, list), new TestEvent()),
                json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle()
                        .map(resp -> {
                            String ids = (String) resp.get("ids");
                            int commaCount = ids.split(",").length;
                            assertThat(commaCount, is(list.size()));

                            String indexes = (String) resp.get("indexes");
                            commaCount = indexes.split(",").length;
                            assertThat(commaCount, is(list.size()));

                            String names = (String) resp.get("names");
                            commaCount = names.split(",").length;
                            assertThat(commaCount, is(list.size()));

                            String idsFromObject = (String) resp.get("idsFromObject");
                            commaCount = idsFromObject.split(",").length;
                            assertThat(commaCount, is(list.size()));

                            list.forEach(doc -> {
                                assertThat(ids, containsString(doc.id));
                                assertThat(idsFromObject, containsString(doc.id));
                                assertThat(indexes, containsString(String.valueOf(doc.idx)));
                                assertThat(names, containsString(doc.name));
                            });
                            return resp;
                        }));
    }

    @Test
    public void testMapAccess() throws IOException {
        String func = "testMapAccess";
        Map<Object, Object> map = Map.of(
                "foo", "bar",
                "isValid", true,
                9, 10);

        runTest(func,
                ctx -> Pair.of(new TestMapContext(ctx, logger, map), new TestEvent()),
                json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle()
                        .map(resp -> {
                            assertThat(resp.containsKey("mapJson"), is(true));
                            assertThat(resp.get("mapJson").toString(), containsString("[\"foo\",\"bar\"]"));
                            assertThat(resp.get("mapJson").toString(), containsString("[\"isValid\",true]"));
                            assertThat(resp.get("mapJson").toString(), containsString("[9,10]"));
                            return resp;
                        }));

        String[] expected = map.entrySet().stream()
                .map(entry -> String.format("%s = %s", entry.getKey(), entry.getValue()))
                .toArray(String[]::new);
        ArgumentCaptor<String> infoMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(map.size())).info(infoMsg.capture());
        assertThat(infoMsg.getAllValues(), containsInAnyOrder(expected));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testNullAndUndefined() throws IOException {
        String func = "testNullAndUndefined";
        runTest(func,
                ctx -> Pair.of(new TestNullAndUndefinedContext(ctx, logger), new TestEvent()),
                json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle()
                        .map(resp -> {
                            assertThat(resp.get("name"), is("testNullAndUndefined"));
                            assertThat(resp.get("index"), is(5));
                            assertThat(resp.containsKey("isNull"), is(false));
                            assertThat(resp.containsKey("isUndefined"), is(false));
                            assertThat(resp.containsKey("data"), is(true));

                            Map<String, Object> subData = (Map<String, Object>) resp.get("data");
                            assertThat(subData.get("id"), is("0123456789"));
                            assertThat(subData.get("valid"), is(true));
                            assertThat(subData.containsKey("isNull"), is(false));
                            assertThat(subData.containsKey("isUndefined"), is(false));

                            List<Object> arr = (List<Object>) subData.get("array");
                            Map<String, Object> arrData = (Map<String, Object>) arr.get(0);
                            assertThat(arrData.get("name"), is("testNullAndUndefined-0"));
                            assertThat(arrData.containsKey("isNull"), is(false));
                            assertThat(arrData.containsKey("isUndefined"), is(false));
                            return resp;
                        }));
    }

    @Test
    public void testObjectAssign() throws IOException {
        String func = "testObjectAssign";
        Map<String, Object> event = new HashMap<>();
        event.put("foo", "bar");
        event.put("valid", false);

        Map<String, Object> data = new HashMap<>();
        data.put("foo2", "bar2");
        data.put("foo3", "bar3");
        data.put("valid", true);

        runTest(func,
                ctx -> Pair.of(new TestObjectAssignContext(ctx, logger, data), new TestObjectAssignEvent(event)),
                json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle()
                        .map(resp -> {
                            assertThat(resp.size(), is(4));
                            assertThat(resp.get("foo"), is(event.get("foo")));
                            assertThat(resp.get("valid"), is(data.get("valid")));
                            assertThat(resp.get("foo2"), is(data.get("foo2")));
                            assertThat(resp.get("foo3"), is(data.get("foo3")));
                            return resp;
                        }));
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testJavaScriptNative() throws IOException {
        String func = "testJavaScriptNative";
        int docCount = 5;
        int valCount = 10;
        TestJavaScriptNativeEventData eventData = new TestJavaScriptNativeEventData(docCount, valCount, "native-");
        TestJavaScriptNativeEventData origEventData = SerializationUtils.clone(eventData);

        runTest(func,
                ctx -> Pair.of(new TestContext(ctx, logger), new TestJavaScriptNativeEvent(eventData)),
                json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle()
                        .map(resp -> {
                            List<Integer> arrayMap = IntStream.range(0, valCount)
                                    .filter(i -> i % 2 == 0)
                                    .map(i -> i + 100)
                                    .boxed().collect(Collectors.toList());
                            String arrayStr = arrayMap.stream().map(String::valueOf).collect(Collectors.joining("-"));

                            assertThat(resp.get("arrayMap"), is(arrayMap));
                            assertThat(resp.get("arrayStr"), is(arrayStr));
                            assertThat((List<String>) resp.get("objKeys"),
                                    containsInAnyOrder("id", "documents", "values", "documentMap"));
                            assertThat(resp.get("hasOwnId"), is(eventData.getId()));
                            return resp;
                        }));

        ArgumentCaptor<String> infoMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(docCount * 2)).info(infoMsg.capture());
        List<String> allLogs = infoMsg.getAllValues();

        List<String> docLogs = allLogs.stream().filter(str -> str.startsWith("doc")).collect(Collectors.toList());
        assertThat(docLogs.size(), is(docCount));
        for (int i = 0; i < docCount; i++) {
            var doc = origEventData.getDocuments().get(i);
            assertThat(docLogs.get(i),
                    is(String.format("doc = %d | %s | %s", doc.getIdx(), doc.getName(), doc.getId())));
        }

        List<String> mapLogs = allLogs.stream().filter(str -> str.startsWith("entry")).collect(Collectors.toList());
        assertThat(mapLogs.size(), is(docCount));
        mapLogs.forEach(log -> {
            String[] baseParts = log.split("=");
            String[] mapParts = baseParts[1].split(">");
            String id = mapParts[0].trim();
            var logDoc = Json.decodeValue(mapParts[1].trim(), TestJavaScriptNativeEventDataDoc.class).get();
            var mapDoc = eventData.getDocumentMap().get(id);
            assertNotNull("No document with ID " + id, mapDoc);
            assertThat(logDoc, is(mapDoc));
        });
    }

    @Test
    public void testJsonStringify() throws IOException {
        String func = "testJsonStringify";
        JsonObject eventData = new JsonObject(
                ResourceUtils.loadResource("/polyglot/interop/json-stringify-data.json", getClass()));

        runTest(func,
                ctx -> Pair.of(new TestContext(ctx, logger), new TestJsonStringifyEvent(eventData.getMap())),
                json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle()
                        .map(resp -> {
                            assertTrue(resp.containsKey("begin"));

                            JsonObject jsObj = new JsonObject(resp.get("begin").toString());
                            assertThat(jsObj.getInteger("schemaVersion"), is(1));
                            assertThat(jsObj.getString("id"), is("u653c0ba-b0c0-4831-bdb0-97025d7d0fc8"));

                            JsonObject data = jsObj.getJsonObject("data");
                            assertThat(data, is(notNullValue()));
                            assertThat(data.getLong("firstTriggerTimestamp"), is(1716273873214L));

                            assertTrue(resp.containsKey("end"));
                            assertThat(resp.get("begin"), is(not(resp.get("end"))));

                            var complianceReportRecord = new JsonObject(resp.get("end").toString())
                                    .getJsonObject("data")
                                    .getJsonObject("complianceReportRecord");
                            var queryStatusResponses = complianceReportRecord
                                    .getJsonArray("complianceReportsQueryStatusRequestResponse");
                            assertThat(queryStatusResponses, is(notNullValue()));
                            assertThat(queryStatusResponses.size(), is(1));

                            var statusResponse = queryStatusResponses.getJsonObject(0);
                            assertThat(statusResponse.getString("reportResponseStatus"), is("ACCEPTED"));

                            assertTrue(resp.containsKey("requestResponseBefore"));
                            var requestResponseBefore = new JsonObject(resp.get("requestResponseBefore").toString());
                            var requestResponseAfter = complianceReportRecord
                                    .getJsonArray("complianceReportsRequestResponse")
                                    .getJsonObject(0);
                            // Verify existing fields are copied over
                            requestResponseBefore.iterator().forEachRemaining(entry ->
                                    assertThat(requestResponseAfter.getValue(entry.getKey()), is(entry.getValue())));
                            // Verify new fields were added
                            assertThat(requestResponseAfter.getBoolean("processingCompleted"), is(true));
                            assertThat(requestResponseAfter.getString("reportResponseStatus"), is("SUCCESS"));
                            return resp;
                        }));
    }

    @Test
    public void testUseJavaObject() throws IOException {
        String data = ResourceUtils.loadResource("/data/productTrack/data.json", getClass());

        long time = testUseJavaObjectRunner(data);
        System.out.println("**** testUseJavaObject: " + time + " ms");
    }

    private long testUseJavaObjectRunner(String data) throws IOException {
        String func = "testUseJavaObject";
        PRODUCTTRACKCanonicalSomShipmentV2 shipment =
                Json.decodeValue(data, PRODUCTTRACKCanonicalSomShipmentV2.class).get();

        long startTime = System.currentTimeMillis();
        runTest(func,
                ctx -> Pair.of(new TestContext(ctx, logger), new TestJsonStringifyEvent(shipment)),
                json -> Json.decodeValue(json, TypeReferences.MAP_STRING_OBJECT).toSingle()
                        .map(resp -> {
                            assertThat(resp.get("commissionEventCount"), is(100));
                            assertThat(resp.get("aggregationEventCount"), is(1));
                            assertThat(resp.get("childQuantity"), is(200));
                            assertThat(resp.get("serialNumberListCount"), is(7));
                            assertThat(resp.get("transactionStatementType"), is("MEETSALLAPPLICABLETSREQTS"));
                            assertThat(resp.get("controlFileHeader").toString(), containsString("\"foo\":\"bar\""));
                            assertThat(resp.get("controlFileHeader").toString(), not(containsString("\"isRemoved\"")));
                            assertFalse(resp.containsKey("isUndefined"));

                            String transactionStatementsJson = (String) resp.get("transactionStatementsJson");
                            assertThat(transactionStatementsJson,
                                    containsString("\"transactionStatementAvailableIndicator\":true"));
                            assertThat(transactionStatementsJson,
                                    containsString("\"transactionStatementType\":\"MEETSALLAPPLICABLETSREQTS\""));
                            assertThat(transactionStatementsJson,
                                    containsString("\"transactionStatementText\":\"Seller has complied with each applicable subsection of FDCA Sec. 581(27)(A)-(G).\""));
                            return resp;
                        }));
        return System.currentTimeMillis() - startTime;
    }

    @Test
    public void testPerformance() {
        System.out.println("***** Running performance test...");
        String json = ResourceUtils.loadResource("/data/productTrack/data.json", getClass());
        PRODUCTTRACKCanonicalSomShipmentV2 shipment =
                Json.decodeValue(json, PRODUCTTRACKCanonicalSomShipmentV2.class).get();

        // Run each language once to prime GraalVM
        Arrays.stream(Language.values())
                .filter(Language::isExecutable)
                .forEach(lang -> testPerformance(lang, shipment));

        // Run tests again and display results
        Arrays.stream(Language.values())
                .filter(Language::isExecutable)
                .forEach(lang -> System.out.printf(">> %20s : %s\n", lang, testPerformance(lang, shipment)));
    }

    private Map<String, Stopwatch> testPerformance(Language language, Object data) {
        PolyglotEngine engine = PolyglotEngine.builder()
                .withLanguage(language)
                .withFileSystem(fileSystem)
                .withLogger(logger)
                .withVertx(vertx)
                .withMetricRegistry(metricRegistry)
                .withAllowAccess(Collections.singletonList(HostExport.class))
                .withDebugOptions(new EngineDebugOptions())
                .build();

        PolyglotContext ctx = engine.newContext();
        try {
            ctx.close();
        } catch (IOException e) {
            e.printStackTrace();
        }

        Stopwatch createContextStopwatch = Stopwatch.createUnstarted();
        Stopwatch createInteropStopwatch = Stopwatch.createUnstarted();
        Stopwatch toGuestObjectStopwatch = Stopwatch.createUnstarted();
        Stopwatch runStopwatch = Stopwatch.createStarted();
        for (int i = 0; i < 2; i++) {
            createContextStopwatch.start();
            PolyglotContext context = engine.newContext();
            createContextStopwatch.stop();
            try (context) {
                createInteropStopwatch.start();
                PolyglotInterop interop = PolyglotInterop.builder()
                        .withLanguage(language)
                        .withLogger(logger)
                        .withContext(context)
                        .build();
                createInteropStopwatch.stop();

                for (int j = 0; j < 5; j++) {
                    toGuestObjectStopwatch.start();
                    Value value = interop.toGuestObject(data);
                    toGuestObjectStopwatch.stop();
                    assertThat(value, is(notNullValue()));
                }
            } catch (Exception ex) {
                ex.printStackTrace();
            }
        }
        runStopwatch.stop();

        return Map.of(
                "createContext", createContextStopwatch,
                "createInterop", createInteropStopwatch,
                "toGuestObject", toGuestObjectStopwatch,
                "fullRun", runStopwatch
        );
    }

    private void runTest(String functionName,
                         Function<PolyglotContext, Pair<TestContext, TestEvent>> getTestParams,
                         Function<String, Single<?>> chain) throws IOException {
        int timeout = 60000;
        try (PolyglotEngine engine = createEngine()) {
            try (PolyglotContext context = engine.newContext()) {
                PolyglotSource source = createSource(rootDirectory.resolve(FILENAME));
                PolyglotExecutor executor = createExecutor();
                var params = getTestParams.apply(context);
                executor.execute(context, source, logger, timeout, functionName, params.getLeft(), params.getRight())
                        .flatMap(chain::apply)
                        .test()
                        //.awaitCount(1)
                        .await()
                        .assertNoErrors();
            } catch (InterruptedException ex) {
                throw new RuntimeException(ex);
            }
        }
    }

    @PolyglotHostObject
    public static class TestContext {
        protected final ContextLogger logger;
        protected final PolyglotInterop interop;

        private TestContext(PolyglotContext context, ContextLogger logger) {
            this.logger = logger;
            this.interop = PolyglotInterop.builder()
                    .withContext(context)
                    .withLanguage(Language.JavaScript)
                    .withLogger(logger)
                    .build();
        }

        @HostAccess.Export
        public void log(String message) {
            logger.info(message);
        }
    }

    @PolyglotHostObject
    public static class TestListContext extends TestContext {
        private final List<TestJavaScriptNativeEventDataDoc> list;

        private TestListContext(PolyglotContext context,
                                ContextLogger logger,
                                List<TestJavaScriptNativeEventDataDoc> list) {
            super(context, logger);
            this.list = list;
        }

        @HostAccess.Export
        public Value getList() {
            return interop.toGuestObject(list);
        }

        @HostAccess.Export
        public Value getIntList() {
            var intList = list.stream().map(TestJavaScriptNativeEventDataDoc::getIdx).collect(Collectors.toList());
            return interop.toGuestObject(intList);
        }

        @HostAccess.Export
        public Value getStringList() {
            var strList = list.stream().map(TestJavaScriptNativeEventDataDoc::getName).collect(Collectors.toList());
            return interop.toGuestObject(strList);
        }

        @HostAccess.Export
        public Value getObjectWithStringList() {
            var strList = list.stream().map(TestJavaScriptNativeEventDataDoc::getId).collect(Collectors.toList());
            return interop.toGuestObject(new ObjectWithList(strList));
        }

        public static class ObjectWithList {
            private final List<String> list;

            public ObjectWithList(List<String> list) {
                this.list = list;
            }

            public List<String> getList() {
                return list;
            }
        }
    }

    @PolyglotHostObject
    public static class TestMapContext extends TestContext {
        private final Map<Object, Object> map;

        private TestMapContext(PolyglotContext context, ContextLogger logger, Map<Object, Object> map) {
            super(context, logger);
            this.map = map;
        }

        @HostAccess.Export
        public Value getMap() {
            return Value.asValue(map);
        }
    }

    @PolyglotHostObject
    public static class TestNullAndUndefinedContext extends TestContext {
        private TestNullAndUndefinedContext(PolyglotContext context, ContextLogger logger) {
            super(context, logger);
        }

        @HostAccess.Export
        public void setData(JsonObject data) {
            assertThat(data, is(notNullValue()));
            assertThat(data.getString("name"), is("testNullAndUndefined"));
            assertThat(data.getInteger("index"), is(5));
            assertThat(data.containsKey("isNull"), is(false));
            assertThat(data.containsKey("isUndefined"), is(false));
            assertThat(data.containsKey("data"), is(true));

            JsonObject subData = data.getJsonObject("data");
            assertThat(subData.getString("id"), is("0123456789"));
            assertThat(subData.getBoolean("valid"), is(true));
            assertThat(subData.containsKey("isNull"), is(false));
            assertThat(subData.containsKey("isUndefined"), is(false));
        }
    }

    @PolyglotHostObject
    public static class TestObjectAssignContext extends TestContext {
        private final Map<String, Object> data;

        private TestObjectAssignContext(PolyglotContext context, ContextLogger logger, Map<String, Object> data) {
            super(context, logger);
            this.data = data;
        }

        @HostAccess.Export
        public Value getData() {
            return Value.asValue(ProxyObject.fromMap(data));
        }
    }

    public static class TestEvent {
    }

    public static class TestObjectAssignEvent extends TestEvent {
        private final Map<String, Object> payload;

        public TestObjectAssignEvent(Map<String, Object> payload) {
            this.payload = payload;
        }

        public Object getPayload() {
            return payload;
        }

        @Override
        public String toString() {
            return "TestObjectAssignEvent{" +
                    "payload=" + payload +
                    '}';
        }
    }

    public static class TestJavaScriptNativeEvent extends TestEvent {
        private final TestJavaScriptNativeEventData data;

        public TestJavaScriptNativeEvent(TestJavaScriptNativeEventData data) {
            this.data = data;
        }

        public TestJavaScriptNativeEventData getData() {
            return data;
        }
    }

    @SuppressWarnings("unused")
    public static class TestJavaScriptNativeEventData implements Serializable {
        private final String id = uuid();
        private final List<TestJavaScriptNativeEventDataDoc> documents;
        private final List<Integer> values;
        private final Map<String, TestJavaScriptNativeEventDataDoc> documentMap;

        public TestJavaScriptNativeEventData(int docCount, int valCount, String prefix) {
            this.documents = IntStream.range(0, docCount)
                    .mapToObj(i -> new TestJavaScriptNativeEventDataDoc(i, prefix + i))
                    .collect(Collectors.toList());
            this.values = IntStream.range(0, valCount).boxed().collect(Collectors.toList());
            this.documentMap = this.documents.stream()
                    .map(doc -> Pair.of(doc.id, doc))
                    .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
        }

        public String getId() {
            return id;
        }

        public List<TestJavaScriptNativeEventDataDoc> getDocuments() {
            return documents;
        }

        public List<Integer> getValues() {
            return values;
        }

        public Map<String, TestJavaScriptNativeEventDataDoc> getDocumentMap() {
            return documentMap;
        }
    }

    @SuppressWarnings("unused")
    public static class TestJavaScriptNativeEventDataDoc implements Serializable {
        private final String id = uuid();
        private final int idx;
        private final String name;

        public TestJavaScriptNativeEventDataDoc() {
            this(-1, null);
        }

        public TestJavaScriptNativeEventDataDoc(int idx, String name) {
            this.idx = idx;
            this.name = name;
        }

        public String getId() {
            return id;
        }

        public int getIdx() {
            return idx;
        }

        public String getName() {
            return name;
        }

        @Override
        public boolean equals(Object other) {
            if (this == other) {
                return true;
            }

            if (other == null || getClass() != other.getClass()) {
                return false;
            }

            TestJavaScriptNativeEventDataDoc that = (TestJavaScriptNativeEventDataDoc) other;
            return new EqualsBuilder()
                    .append(idx, that.idx)
                    .append(id, that.id)
                    .append(name, that.name)
                    .isEquals();
        }

        @Override
        public int hashCode() {
            return new HashCodeBuilder(17, 37)
                    .append(id)
                    .append(idx)
                    .append(name)
                    .toHashCode();
        }
    }

    @JsonInclude(JsonInclude.Include.NON_NULL)
    public static class TestJsonStringifyEvent extends TestEvent implements TLObject {
        private final Object payload;

        public TestJsonStringifyEvent(Object payload) {
            this.payload = payload;
        }

        public Object getPayload() {
            return payload;
        }
    }
}
