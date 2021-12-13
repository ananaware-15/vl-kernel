package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.reflect.FieldUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class SchemasRepoTest {
    private final ContextLogger logger = PowerMockito.mock(ContextLogger.class);
    private final String appName = "test";
    private final Vertx vertx = Vertx.vertx();

    @Before
    public void beforeEach() {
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
                JsUtils.class,
                "JS_DIRECTORY",
                JsUtils.getJarResourceFullPath("js"),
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

    private ModuleContext createModuleContext(String moduleName) {
        return ModuleContext.builder()
                .withApplicationId(uuid())
                .withAppName(appName)
                .withModuleName(moduleName)
                .withDeployedAt(JsUtils.JS_DIRECTORY + "/" + moduleName)
                .build();
    }
}