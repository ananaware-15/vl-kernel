package com.tracelink.dnp.sdk.context;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.fabric8.zjsonpatch.JsonDiff;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.lang3.RandomUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class SchemasRepoTest {
    private final ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(SchemasRepoTest.class));
    private final String appName = "test";
    private SchemasRepo schemasRepo;
    final String APPNAME1 = "app1";

    @Before
    public void beforeEach() {
        var contextLogger = UnitTestUtils.createUnitTestLogger(SchemasRepoTest.class);
        schemasRepo = SchemasRepo.getInstance(contextLogger);
    }

    @After
    public void afterEach() {
        schemasRepo.reset();
    }

    @Test
    public void loadJarSchemasToCacheRepo() {
        loadJarSchemas();
        //assert the schemas of an existing app
        Map<String, String> schemasMap = schemasRepo.getSchemasForApp(appName).blockingGet();
        //ensure that only the jar schemas were loaded.
        assertEquals(9, schemasMap.size());
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:error-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:npe-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/foo:bar:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/foo:bar-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("types/type-event.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("vdbschemas/demo-motd_TestPboTL79913_v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("vdbmappings/demo-motd_TestPboTL79913_v1.mapping.json")));
        assertFalse(schemasMap.containsKey("relationships/no-relation.json"));

        //assert that there are no schemas of a fake app
        assertTrue(schemasRepo.getSchemasForApp("fakeApp").blockingGet().isEmpty());
    }

    private void loadJarSchemas() {
        String moduleName = "jarModule1";
        schemasRepo
                .loadJarSchemasToCacheRepo(createModuleContext(moduleName), HelloResponseSchema.class)
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void loadJsSchemasToCacheRepo() {
        loadJsSchemas();
        //assert the schemas of an existing app
        Map<String, String> schemasMap = schemasRepo.getSchemasForApp(appName).blockingGet();
        //ensure that only the JS schemas were loaded.
        assertEquals(3, schemasMap.size());
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-world:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-world-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("types/js:event:v1.json")));
        assertFalse(schemasMap.containsKey("relationships/no-relation.json"));

        //assert that there are no schemas of a fake app
        assertTrue(schemasRepo.getSchemasForApp("fakeApp").blockingGet().isEmpty());
    }

    private void loadJsSchemas() {
        Try.run(() -> FieldUtils.writeDeclaredStaticField(
                TestUtils.class,
                "JS_DIRECTORY",
                TestUtils.getJarResourceFullPath("js"),
                true)
        ).onFailure(ex -> fail(ex.getMessage()));

        String moduleName = "module1";
        schemasRepo.loadJsSchemasToCacheRepo(createModuleContext(moduleName))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void loadJarAndJsSchemasToCacheRepo() {
        loadJarSchemas();
        loadJsSchemas();

        //assert the schemas of an existing app
        Map<String, String> schemasMap = schemasRepo.getSchemasForApp(appName).blockingGet();
        assertEquals(12, schemasMap.size());

        //ensure that the JS schemas were loaded.
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-world:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-world-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("types/type-event.json")));
        assertFalse(schemasMap.containsKey("relationships/no-relation.json"));
        //ensure that the jar schemas were loaded.
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:error-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:npe-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/foo:bar:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/foo:bar-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("types/type-event.json")));
        assertFalse(schemasMap.containsKey("relationships/no-relation.json"));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("vdbschemas/demo-motd_TestPboTL79913_v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("vdbmappings/demo-motd_TestPboTL79913_v1.mapping.json")));

        //assert that there are no schemas of a fake app
        assertTrue(schemasRepo.getSchemasForApp("fakeApp").blockingGet().isEmpty());
    }

    @Test
    public void testNotifyConcurrency() {
        List<Integer> versions = IntStream.range(0, 40).boxed().collect(Collectors.toList());
        Observable.fromIterable(versions)
                .flatMapCompletable(idx -> Completable.defer(() -> appendSchemas(idx))
                        .subscribeOn(Schedulers.io()))
                .blockingAwait();

        Mockito.verify(logger, Mockito.never()).error(anyString(), any(Throwable.class));
    }

    @Test
    public void testRemoveTopLevelAttributes() {
//        String dnpSubtypeMappingWithTopLevel = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHikeSubtype.mapping.json");
//        String dnpSubtypeMappingWithoutTopLevel = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHikeSubtypeWithoutTopLevel.mapping.json");

        String dnpSubtypeMappingWithTopLevel = "{\"properties\":{\"appName\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"dataspace\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"ownerId\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"contextualOwnerId\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"schemaId\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"subType\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"id\":{\"type\":\"keyword\",\"index\":false,\"store\":false},\"tiebreakerId\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"creationDateTime\":{\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"index\":true,\"store\":true},\"lastUpdatedDateTime\":{\"type\":\"long\",\"index\":false,\"store\":false},\"createdByUserId\":{\"type\":\"keyword\",\"index\":false,\"store\":false},\"lastUpdatedByUserId\":{\"type\":\"keyword\",\"index\":false,\"store\":false},\"schemaVersion\":{\"type\":\"integer\",\"index\":false,\"store\":false},\"objectType\":{\"type\":\"keyword\",\"index\":true,\"store\":true},\"objectTypeSchemaVersion\":{\"type\":\"integer\",\"index\":false,\"store\":false},\"dataVersion\":{\"type\":\"integer\",\"index\":false,\"store\":false},\"tlqe:dnpUser\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_1_ext_CustAttrInt\":{\"type\":\"integer\",\"index\":true,\"store\":true},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_CustAttrInt\":{\"type\":\"integer\",\"index\":true,\"store\":true},\"fkPartnerNetworkNodeId\":{\"type\":\"text\",\"index\":true,\"store\":true},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_1_ext_CustAttr\":{\"type\":\"text\",\"index\":true,\"store\":true},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_CustAttr\":{\"type\":\"text\",\"index\":true,\"store\":true},\"ext_membershipDetails\":{\"type\":\"nested\",\"properties\":{\"tlqeS3OrderMemberShipEndDate\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeS3OrderMemberShipStartDate\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_1_ext_membershipType\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_membershipType\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_membershipPrice\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom1_ext_membershipPrice\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom2_ext_membershipPrice\":{\"index\":true,\"store\":true,\"type\":\"long\"}}},\"username\":{\"type\":\"text\",\"analyzer\":\"standard\",\"index\":true,\"store\":true},\"age\":{\"type\":\"integer\",\"index\":true,\"store\":true},\"high-school\":{\"type\":\"text\",\"index\":true,\"store\":true},\"college\":{\"type\":\"search_as_you_type\",\"index\":true,\"store\":true},\"address\":{\"properties\":{\"country\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"state\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"city\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true}}},\"birthday\":{\"properties\":{\"year\":{\"type\":\"integer\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"month\":{\"type\":\"integer\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"day\":{\"type\":\"integer\",\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"index\":true,\"store\":true}}},\"phones\":{\"type\":\"nested\",\"properties\":{\"phoneNumberType\":{\"type\":\"search_as_you_type\",\"index\":true,\"store\":true},\"phoneNumberValue\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"lines\":{\"properties\":{\"lineType\":{\"type\":\"text\",\"index\":false,\"store\":false},\"lineValue\":{\"type\":\"text\",\"index\":true,\"store\":true}}}}},\"hobbies\":{\"type\":\"nested\",\"properties\":{\"name\":{\"type\":\"text\",\"index\":false,\"store\":false},\"location\":{\"type\":\"text\",\"index\":true,\"store\":true},\"tag\":{\"type\":\"search_as_you_type\",\"index\":true,\"store\":true},\"organization\":{\"type\":\"nested\",\"properties\":{\"name\":{\"type\":\"text\",\"index\":true,\"store\":true},\"founded\":{\"type\":\"integer\",\"index\":true,\"store\":true}}}}}}}}}";
        String dnpSubtypeMappingWithoutTopLevel = "{\"properties\":{\"tlqe:dnpUser\":{\"properties\":{\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_1_ext_CustAttrInt\":{\"type\":\"integer\",\"index\":true,\"store\":true},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_CustAttrInt\":{\"type\":\"integer\",\"index\":true,\"store\":true},\"fkPartnerNetworkNodeId\":{\"type\":\"text\",\"index\":true,\"store\":true},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_1_ext_CustAttr\":{\"type\":\"text\",\"index\":true,\"store\":true},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_CustAttr\":{\"type\":\"text\",\"index\":true,\"store\":true},\"ext_membershipDetails\":{\"type\":\"nested\",\"properties\":{\"tlqeS3OrderMemberShipEndDate\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"tlqeS3OrderMemberShipStartDate\":{\"index\":false,\"store\":false,\"type\":\"text\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_1_ext_membershipType\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_membershipType\":{\"index\":true,\"store\":true,\"type\":\"keyword\",\"fields\":{\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}}},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom_ext_membershipPrice\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom1_ext_membershipPrice\":{\"index\":true,\"store\":true,\"type\":\"long\"},\"e45b8bd8-1b95-4b4e-9f7e-da1071ac3b0a_ext_custom2_ext_membershipPrice\":{\"index\":true,\"store\":true,\"type\":\"long\"}}},\"username\":{\"type\":\"text\",\"analyzer\":\"standard\",\"index\":true,\"store\":true},\"age\":{\"type\":\"integer\",\"index\":true,\"store\":true},\"high-school\":{\"type\":\"text\",\"index\":true,\"store\":true},\"college\":{\"type\":\"search_as_you_type\",\"index\":true,\"store\":true},\"address\":{\"properties\":{\"country\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"state\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"city\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true}}},\"birthday\":{\"properties\":{\"year\":{\"type\":\"integer\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"month\":{\"type\":\"integer\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"day\":{\"type\":\"integer\",\"fields\":{\"keyword\":{\"type\":\"keyword\"},\"normalized\":{\"type\":\"keyword\",\"normalizer\":\"lowercase\"}},\"index\":true,\"store\":true}}},\"phones\":{\"type\":\"nested\",\"properties\":{\"phoneNumberType\":{\"type\":\"search_as_you_type\",\"index\":true,\"store\":true},\"phoneNumberValue\":{\"type\":\"text\",\"fields\":{\"keyword\":{\"type\":\"keyword\"}},\"index\":true,\"store\":true},\"lines\":{\"properties\":{\"lineType\":{\"type\":\"text\",\"index\":false,\"store\":false},\"lineValue\":{\"type\":\"text\",\"index\":true,\"store\":true}}}}},\"hobbies\":{\"type\":\"nested\",\"properties\":{\"name\":{\"type\":\"text\",\"index\":false,\"store\":false},\"location\":{\"type\":\"text\",\"index\":true,\"store\":true},\"tag\":{\"type\":\"search_as_you_type\",\"index\":true,\"store\":true},\"organization\":{\"type\":\"nested\",\"properties\":{\"name\":{\"type\":\"text\",\"index\":true,\"store\":true},\"founded\":{\"type\":\"integer\",\"index\":true,\"store\":true}}}}}}}}}";
        ObjectMapper mapper = new ObjectMapper();
        Single.just(SchemasRepo.removeTopLevelFields(dnpSubtypeMappingWithTopLevel))
                .map(mappingToCheck -> {
                    JsonNode differenceInJsons = JsonDiff.asJson(mapper.readTree(mappingToCheck),
                            mapper.readTree(dnpSubtypeMappingWithoutTopLevel));
                    assertTrue(differenceInJsons.isEmpty());
                    return mappingToCheck;
                }).blockingGet();
    }

    @Test
    public void testNotify() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        TestObserver observer = new TestObserver(logger, 0, latch);
        schemasRepo.addListener(observer);

        Map<String, String> schemas = generateSchemas(0);
        schemasRepo.appendSchemasForApp(APPNAME1, schemas, null)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Notify should have received all schemas
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertThat(observer.getNotifyCount(), is(1));
        Map<String, String> lastNotify = observer.getLastNotify();
        assertThat(lastNotify, is(schemas));

        // Reset count down latch
        latch = new CountDownLatch(1);
        observer.setLatch(latch);

        // Add one new schema to the list
        String newSchemaName = "1:1:test";
        String newSchemaValue = uuid();
        schemas.put(newSchemaName, newSchemaValue);
        schemasRepo.appendSchemasForApp(APPNAME1, schemas, null)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Notify should only have the new schema
        assertTrue(latch.await(10, TimeUnit.SECONDS));
        assertThat(observer.getNotifyCount(), is(2));
        lastNotify = observer.getLastNotify();
        assertThat(lastNotify.size(), is(1));
        assertThat(lastNotify.containsKey(newSchemaName), is(true));
        assertThat(lastNotify.get(newSchemaName), is(newSchemaValue));

        // Reset count down latch
        latch = new CountDownLatch(1);
        observer.setLatch(latch);

        // Send the same schema list again
        schemasRepo.appendSchemasForApp(APPNAME1, schemas, null)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Observer should not have been notified
        assertThat(observer.getNotifyCount(), is(2));
        assertThat(latch.getCount(), is(1L));
    }

    @Test
    public void testNotifyAfterAppend() throws InterruptedException {
        // Add the schemas to the repo
        Map<String, String> schemas = generateSchemas(0);
        schemasRepo.appendSchemasForApp(APPNAME1, schemas, null)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Add new observer
        CountDownLatch latch = new CountDownLatch(1);
        TestObserver observer = new TestObserver(logger, 0, latch);
        schemasRepo.addListener(observer);
        assertTrue(latch.await(10, TimeUnit.SECONDS));

        // Observer should have been notified of existing schemas
        assertThat(observer.getNotifyCount(), is(1));
        Map<String, String> lastNotify = observer.getLastNotify();
        assertThat(lastNotify, is(schemas));
    }

    @Test
    public void testGetESMappingsForApp() {
        // At first its empty
        schemasRepo.getSchemasForApp(APPNAME1)
                .doOnSuccess(map -> assertThat(map, is(notNullValue())))
                .doOnSuccess(map -> assertThat(map.size(), is(0)))
                .test()
                .assertNoErrors();

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTestNew").getPath());

        io.reactivex.observers.TestObserver<Integer> test = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME1, schemas))
                .andThen(schemasRepo.getSchemasForApp(APPNAME1))
                .map(Map::size)
                .doOnSuccess(size -> assertThat(size, is(6)))
                .test()
                .assertNoErrors();
        test.dispose();

        schemasRepo.getESMappingsForApp(APPNAME1);
    }

    @Test
    public void testGetESMappingsForAppWithSchemaVersion() {
        // At first its empty
        schemasRepo.getSchemasForApp(APPNAME1)
                .doOnSuccess(map -> assertThat(map, is(notNullValue())))
                .doOnSuccess(map -> assertThat(map.size(), is(0)))
                .test()
                .assertNoErrors();

        // Load schemas
        Path testSchemaPath = Paths.get(getClass().getClassLoader().getResource("schemas/loadSchemasTestNew").getPath());

        io.reactivex.observers.TestObserver<Integer> test = schemasRepo.getSchemasFromDirPath(testSchemaPath)
                .flatMapCompletable(schemas -> schemasRepo.putSchemasForApp(APPNAME1, schemas))
                .andThen(schemasRepo.getSchemasForApp(APPNAME1))
                .map(Map::size)
                .doOnSuccess(size -> assertThat(size, is(6)))
                .test()
                .assertNoErrors();
        test.dispose();

        schemasRepo.getESMappingsWithSchemaInfo(APPNAME1).stream().forEach(schemaInfo -> {
            if(schemaInfo.getLeft().equals("tlqe-jswvtestapp:tlqeESDnpTest")) {
                assertTrue(schemaInfo.getMiddle().equals(4));
            } else if (schemaInfo.getLeft().equals("tlqe-jswvtestapp:tlqeESJSDnpHike")) {
                assertTrue(schemaInfo.getMiddle().equals(4));
            } else if (schemaInfo.getLeft().equals("tlqe-jswvtestapp:tlqeESJSDnpUser")) {
                assertTrue(schemaInfo.getMiddle().equals(3));
            }
        });
    }

    private Map<String, String> generateSchemas(int idx) {
        return IntStream.range(0, 10)
                .mapToObj(i -> String.format("%d:%d:test", idx, i))
                .map(str -> Pair.of(str, uuid()))
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
    }

    private Completable appendSchemas(int idx) {
        Map<String, String> schemasMap = generateSchemas(idx);

        TestUtils.sleep(RandomUtils.nextInt(10, 500));
        return schemasRepo.appendSchemasForApp(appName, schemasMap, null)
                .andThen(Completable.fromAction(() -> schemasRepo.addListener(new TestObserver(logger, idx))));
    }

    private ModuleContext createModuleContext(String moduleName) {
        return ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName(appName)
                .withModuleName(moduleName)
                .withDeployedAt(TestUtils.JS_DIRECTORY + "/" + moduleName)
                .build();
    }

    private static class TestObserver implements SchemaRepoObserver {

        private final ContextLogger logger;
        private final int idx;
        private final Map<String, String> updateNotify;
        private final AtomicInteger notifyCount = new AtomicInteger();
        private CountDownLatch latch;

        TestObserver(ContextLogger logger, int idx) {
            this(logger, idx, new CountDownLatch(1));
        }

        TestObserver(ContextLogger logger, int idx, CountDownLatch latch) {
            this.logger = logger;
            this.idx = idx;
            this.latch = latch;
            this.updateNotify = Maps.newHashMap();
        }

        public Map<String, String> getLastNotify() {
            return updateNotify;
        }

        public int getNotifyCount() {
            return notifyCount.get();
        }

        public void setLatch(CountDownLatch latch) {
            this.latch = latch;
        }

        @Override
        public Completable update(SchemasRepo repo,
                                  String appName,
                                  Map<String, String> newItems,
                                  ModuleContext moduleContext) {
            return Completable.fromAction(() -> {
                logger.debug("UPDATE {} for idx {} = {}", appName, idx, newItems);
                updateNotify.clear();
                updateNotify.putAll(newItems);
                notifyCount.incrementAndGet();
                latch.countDown();
            });
        }

        @Override
        public Completable remove(SchemasRepo repo, String appName) {
            return Completable.fromAction(() -> logger.debug("REMOVE {} for idx {}", appName, idx));
        }
    }
}