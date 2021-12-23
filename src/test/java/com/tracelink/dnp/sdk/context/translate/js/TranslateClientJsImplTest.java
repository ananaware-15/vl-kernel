package com.tracelink.dnp.sdk.context.translate.js;

import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.redisclient.exception.TLRedisClientException;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisClientHolder.class})
public class TranslateClientJsImplTest extends JsTestBase {
    private static final String scriptLocation = "src/test/resources/js/context/translate/TranslateInEventHandler.js";
    private static final String PROMETHEUS = "00000000-0000-0000-0000-000000000000";

    public TranslateClientJsImplTest() {
        super(scriptLocation);
    }
    private TranslateClientImpl translateClient;
    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static final String APP_KEY_FORMAT = "i18n.app.%s.%s.i18n";
    private static final String detailedKey1 = "incident.welcomeMessage";
    private static final String detailedKey2 = "incident.farewellMessage";
    private static final String detailedKey3 = "incident.currency";
    private static final String detailedKey4 = "apt.incidentName";

    @Before
    public void beforeEach()
            throws Exception {
        super.beforeEach();
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        translateClient = new TranslateClientImpl(dnpContextBuilder, "xyz", dnpContext.transport().events(),
                "en_US", "en-US");
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContextJs, "translateClient", translateClient);
    }

    @Test
    public void testBasicTranslateOperations() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt";
        String v2 = "bye apt";

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("hello apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Hallo apt")
                .withLanguage("de")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("bye apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Tschüss apt")
                .withLanguage("de")
                .withIsRef(false);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);


        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, io.vertx.core.json.Json.encode(data1),
                        detailedKey2, io.vertx.core.json.Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBasicTranslateOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> {
                            assertEquals(v1, x.getString(k1));
                            assertEquals(v2, x.getString(k2));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testBasicTranslateOperationsFailure() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);

        doReturn(Single.error(new TLRedisClientException("Hash Does not exists")))
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testBasicTranslateOperations";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> {
                            assertEquals(k1,x.getString(k1));
                            assertEquals(k2,x.getString(k2));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testPayloadSubstitutionSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt";
        String v2 = "bye apt";

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("hello apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Hallo apt")
                .withLanguage("de")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("bye apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Tschüss apt")
                .withLanguage("de")
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);

        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, io.vertx.core.json.Json.encode(data1),
                        detailedKey2, io.vertx.core.json.Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testPayloadSubstitutionSuccess";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> {
                            assertEquals(v1,x.getString(k1));
                            assertEquals(v2,x.getString(k2));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguageKeysOnlyTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String lang1 = "English";



        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Your total is {{numberFormat unitPrice \"currency\" locale}}")
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testLocaleAndLanguageKeysOnlyTranslateSuccess";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(x.getString(k1), v1))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "English";


        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Your total is {{numberFormat unitPrice \"currency\" locale}}")
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testLocaleAndLanguagePayloadSubstitutionTranslateSuccess";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(x.getString(k1), v1))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocale() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is $1.63";
        String lang1 = "English";


        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Your total is {{numberFormat unitPrice \"currency\" locale}}")
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocale";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(x.getString(k1), v1))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testPayloadSubstitutionTranslateFailure() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is {{BADSTRINGnumberFormat unitPrice \"currency\" locale}}";
        String lang1 = "English";

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v1)
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testPayloadSubstitutionTranslateFailure";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(x.getString(k1), v1)))
                .test().assertNoErrors();
    }

    @Test
    public void testSolutionIdPayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey4);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "English";


        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Your total is {{numberFormat unitPrice \"currency\" locale}}")
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey4, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue("RESOURCE_TABLE:{solution1}", List.of(detailedKey4));
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testSolutionIdPayloadSubstitutionTranslateSuccess";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(x.getString(k1), v1))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    @Test
    public void testAppNamePayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(APP_KEY_FORMAT, "apt" , detailedKey3);
        String k2 = String.format(APP_KEY_FORMAT, "mdm" , detailedKey3);
        String k3 = String.format(APP_KEY_FORMAT, "test-app" , detailedKey3);
        String v1 = "APT Your total is 1,63 \u20AC";
        String v2 = "MDM Your total is 1,63 \u20AC";
        String v3 = "Test-app Your total is 1,63 \u20AC";
        String lang1 = "English";


        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v1)
                .withLanguage(lang1)
                .withIsRef(false);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v2)
                .withLanguage(lang1)
                .withIsRef(false);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v3)
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv3 = List.of(localizedValueTypeDefinitionv3);

        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);
        Data data3 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv3);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        Single<Map<String, String>> allKeysAndValues2 =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data2)));
        Single<Map<String, String>> allKeysAndValues3 =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data3)));
        when(SolutionIdCache.getSolutionId("apt", PROMETHEUS, PROMETHEUS,
                dnpContext.transport().events(), contextLogger))
                .thenReturn(Single.just("rootSolution"));
        when(SolutionIdCache.getSolutionId("mdm", PROMETHEUS, PROMETHEUS,
                dnpContext.transport().events(), contextLogger))
                .thenReturn(Single.just("rootSolution2"));
        when(SolutionIdCache.getSolutionId("test-app", PROMETHEUS, PROMETHEUS,
                dnpContext.transport().events(), contextLogger))
                .thenReturn(Single.just("rootSolution3"));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue("RESOURCE_TABLE:{rootSolution}",
                        List.of(detailedKey3));
        doReturn(allKeysAndValues2)
                .when(redisClient).rxGetMultiHashFieldValue("RESOURCE_TABLE:{rootSolution2}",
                List.of(detailedKey3));
        doReturn(allKeysAndValues3)
                .when(redisClient).rxGetMultiHashFieldValue("RESOURCE_TABLE:{rootSolution3}",
                List.of(detailedKey3));
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);

        final String funcName = "testAppNamePayloadSubstitutionTranslateSuccess";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);

        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> {
                            assertEquals(x.getString(k1), v1);
                            assertEquals(x.getString(k2), v2);
                            assertEquals(x.getString(k3), v3);
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request, JsTestEntity jsTestEntity) {
        String event = Json.encode(request).orElse("");
        return jsTestEntity.asyncExecute(event);
    }

}
