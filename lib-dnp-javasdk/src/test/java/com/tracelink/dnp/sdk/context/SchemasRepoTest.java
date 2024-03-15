package com.tracelink.dnp.sdk.context;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import io.vertx.reactivex.core.Vertx;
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
    private final Vertx vertx = Mockito.mock(Vertx.class);
    private static SchemasRepo schemasRepo;
    final String APPNAME1 = "app1";

    @Before
    public void beforeEach() {
        var contextLogger = UnitTestUtils.createUnitTestLogger(SchemasRepoTest.class);
        schemasRepo = SchemasRepo.getInstance(vertx, contextLogger);
    }

    @After
    public void afterEach() {
        Try.run(() -> FieldUtils.writeStaticField(SchemasRepo.class, "INSTANCE", null, true));
    }

    @Test
    public void loadJarSchemasToCacheRepo() {
        loadJarSchemas();
        //assert the schemas of an existing app
        Map<String, String> schemasMap = SchemasRepo.getInstance(vertx, logger).getSchemasForApp(appName).blockingGet();
        //ensure that only the jar schemas were loaded.
        assertEquals(7, schemasMap.size());
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:error-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:npe-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-request:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/foo:bar:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/foo:bar-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("types/type-event.json")));
        assertFalse(schemasMap.containsKey("relationships/no-relation.json"));

        //assert that there are no schemas of a fake app
        assertTrue(SchemasRepo.getInstance(vertx, logger).getSchemasForApp("fakeApp").blockingGet().isEmpty());
    }

    private void loadJarSchemas() {
        String moduleName = "jarModule1";
        SchemasRepo.getInstance(vertx, logger)
                .loadJarSchemasToCacheRepo(createModuleContext(moduleName), HelloResponseSchema.class)
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void loadJsSchemasToCacheRepo() {
        loadJsSchemas();
        //assert the schemas of an existing app
        Map<String, String> schemasMap = SchemasRepo.getInstance(vertx, logger).getSchemasForApp(appName).blockingGet();
        //ensure that only the JS schemas were loaded.
        assertEquals(3, schemasMap.size());
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-world:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("events/demo:hello-world-response:v1.json")));
        assertTrue(StringUtils.isNotEmpty(schemasMap.get("types/js:event:v1.json")));
        assertFalse(schemasMap.containsKey("relationships/no-relation.json"));

        //assert that there are no schemas of a fake app
        assertTrue(SchemasRepo.getInstance(vertx, logger).getSchemasForApp("fakeApp").blockingGet().isEmpty());
    }

    private void loadJsSchemas() {
        Try.run(() -> FieldUtils.writeDeclaredStaticField(
                TestUtils.class,
                "JS_DIRECTORY",
                TestUtils.getJarResourceFullPath("js"),
                true)
        ).onFailure(ex -> fail(ex.getMessage()));

        String moduleName = "module1";
        SchemasRepo.getInstance(vertx, logger).loadJsSchemasToCacheRepo(createModuleContext(moduleName))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void loadJarAndJsSchemasToCacheRepo() {
        loadJarSchemas();
        loadJsSchemas();

        //assert the schemas of an existing app
        Map<String, String> schemasMap = SchemasRepo.getInstance(vertx, logger).getSchemasForApp(appName).blockingGet();
        assertEquals(10, schemasMap.size());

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

        //assert that there are no schemas of a fake app
        assertTrue(SchemasRepo.getInstance(vertx, logger).getSchemasForApp("fakeApp").blockingGet().isEmpty());
    }

    @Test
    public void testNotifyConcurrency() {
        SchemasRepo schemasRepo = SchemasRepo.getInstance(vertx, logger);
        List<Integer> versions = IntStream.range(0, 40).boxed().collect(Collectors.toList());
        Observable.fromIterable(versions)
                .flatMapCompletable(idx -> Completable.defer(() -> appendSchemas(schemasRepo, idx))
                        .subscribeOn(Schedulers.io()))
                .blockingAwait();

        Mockito.verify(logger, Mockito.never()).error(anyString(), any(Throwable.class));
    }

    @Test
    public void testRemoveTopLevelAttributes() {
        String dnpSubtypeMappingWithTopLevel = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHikeSubtype.mapping.json");
        String dnpSubtypeMappingWithoutTopLevel = ResourceUtils.loadResource("/elasticsearch/mappings/dnpHikeSubtypeWithoutTopLevel.mapping.json");

        Single.just(SchemasRepo.removeTopLevelFields(dnpSubtypeMappingWithTopLevel))
                .map(mappingToCheck -> {
                    ObjectMapper mapper = new ObjectMapper();
                    JsonNode differenceInJsons = JsonDiff.asJson(mapper.readTree(mappingToCheck),
                            mapper.readTree(dnpSubtypeMappingWithoutTopLevel));
                    assertTrue(differenceInJsons.isEmpty());
                    return mappingToCheck;
                }).blockingGet();
    }

    private Completable appendSchemas(SchemasRepo schemasRepo, int idx) {
        Map<String, String> schemasMap = IntStream.range(0, 10)
                .mapToObj(i -> String.format("%d:%d:test", idx, i))
                .map(str -> Pair.of(str, uuid()))
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));

        TestUtils.sleep(RandomUtils.nextInt(10, 500));
        return schemasRepo.appendSchemasForApp(appName, schemasMap)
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

        TestObserver(ContextLogger logger, int idx) {
            this.logger = logger;
            this.idx = idx;
        }

        @Override
        public void update(SchemasRepo repo, String appName, Map<String, String> newItems) {
            logger.debug("UPDATE {} for idx {} = {}", appName, idx, newItems.size());
        }

        @Override
        public void remove(SchemasRepo repo, String appName) {
            logger.debug("REMOVE {} for idx {}", appName, idx);
        }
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
}