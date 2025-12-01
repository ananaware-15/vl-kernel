package com.tracelink.dnp.sdk.context.translate.js;

import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.helper.StringHelpers;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.redis.exception.TLRedisClientException;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.Collectors;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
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

    private static final String SOLUTION_KEY_FORMAT = "i18n.solution.%s.i18n";
    private static final String APP_KEY_FORMAT = "i18n.app.%s.%s.i18n";
    private static final String detailedKey1 = "incident.welcomeMessage";
    private static final String detailedKey2 = "incident.farewellMessage";
    private static final String detailedKey3 = "incident.currency";
    private static final String detailedKey4 = "apt.incidentName";
    private static final String EN_LANG = "en-US";
    private static final String DE_LANG = "de";
    private static final String USER_TOKEN_LANGUAGE_DE = "de";
    private static final String USER_TOKEN_LOCALE_DE = "de";
    private static final String DATASPACE = "default";
    private static final Boolean ignoreSolutionIdLookupException = true;

    @Before
    public void beforeEach()
            throws Exception {
        super.beforeEach();
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        TranslateClientImpl translateClient = new TranslateClientImpl(dnpContextBuilder, "xyz",
                DATASPACE, ignoreSolutionIdLookupException, dnpContext.transport().events(),
                EN_LANG, EN_LANG);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContextJs, "translateClient", translateClient);
    }

    private void initTranslateTests(String v1, String v2, String v3, String v4) {
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, EN_LANG,true);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValues(v3, DE_LANG,false);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValues(v2, EN_LANG,true);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = constructLocalizedValues(v4, DE_LANG,false);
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
    }

    private LocalizedValueTypeDefinition constructLocalizedValues(String v1, String language, boolean isDefault) {
        return new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(isDefault)
                .withValue(v1)
                .withLanguage(language)
                .withIsRef(false);
    }


    private void initTranslateTestsV2(String v1, String v2, String v3, String v4) {
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(v1, EN_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValuesV2(v3, DE_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValuesV2(v2, EN_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = constructLocalizedValuesV2(v4, DE_LANG);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, io.vertx.core.json.Json.encode(data1),
                        detailedKey2, io.vertx.core.json.Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    private com.tracelink.dnp.pojos.resourcemanager.resourcev2
            .LocalizedValueTypeDefinition constructLocalizedValuesV2(String v1, String language) {
        return new com.tracelink.dnp.pojos.resourcemanager.resourcev2.LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v1)
                .withLanguage(language);
    }


    @Test
    public void testBasicTranslateOperationsV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt";
        String v2 = "bye apt";
        initTranslateTestsV2(v1, v2, "Hallo apt", "Tschüss apt");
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
                .awaitCount(1)
                .assertNoErrors();

        String[] expected = Arrays.asList(
                String.format("**** %s => %s", k1, v1),
                String.format("**** %s => %s", k2, v2)).toArray(String[]::new);
        ArgumentCaptor<String> traceMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(3)).trace(traceMsg.capture());
        List<String> msgs = traceMsg.getAllValues();

        String[] stringifyLogParts = msgs.get(0).split("=");
        assertThat(stringifyLogParts.length, is(2));
        assertThat(stringifyLogParts[1], is(not(emptyString())));
        assertThat(stringifyLogParts[1], is(containsString(k1)));
        assertThat(stringifyLogParts[1], is(containsString(k2)));
        assertThat(stringifyLogParts[1], is(containsString(v1)));
        assertThat(stringifyLogParts[1], is(containsString(v2)));

        List<String> forEachMsgs = msgs.stream().filter(str -> str.startsWith("****")).collect(Collectors.toList());
        assertThat(forEachMsgs, containsInAnyOrder(expected));
    }


    @Test
    public void testMissingLanguageKeyAndMissingDefaultV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String v1 = "hello apt";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(v1, EN_LANG);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testMissingLanguageKeyAndMissingDefault";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(k1, x.getString(k1)))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }
    @Test
    public void testMissingLanguageKeyV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTestsV2(v1, v2, "Hallo apt", "Tschüss apt");
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testMissingLanguageKey";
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testEmptyLanguageKeyV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTestsV2(v1, v2, "Hallo apt", "Tschüss apt");
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testEmptyLanguageKey";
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testEmptyLanguageKey_TranslateWithTokenLanguage() {
        TranslateClientImpl translateClient = new TranslateClientImpl(dnpContextBuilder, "xyz",
                DATASPACE, ignoreSolutionIdLookupException, dnpContext.transport().events(),
                USER_TOKEN_LANGUAGE_DE, USER_TOKEN_LOCALE_DE);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContextJs, "translateClient", translateClient);
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        String v3 = "Hallo apt";
        String v4 = "Tschüss apt";
        initTranslateTestsV2(v1, v2, v3, v4);
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testEmptyLanguageKey";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> {
                            assertEquals(v3, x.getString(k1));
                            assertEquals(v4, x.getString(k2));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testPayloadSubstitutionSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "Hello libsdk - apt";
        String v2 = "bye 1244 - apt";
        initTranslateTestsV2("Hello {{name}} - apt", "bye {{ID}} - apt", "Hallo {{name}} - apt",
                "Tschüss {{ID}} - apt");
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
                .awaitCount(1)
                .assertNoErrors();
    }


    // Unfortunately, there's seemingly no way to test TL-48816 as the hypothesis is that
    // the java.lang.reflect.InaccessibleObjectException is somehow related to multiple
    // class loaders used by vertx.
    @Test
    public void testConditionalMessageHubTemplate_TL_48816() throws InterruptedException {
        String hashValue = "template.xtt-link-actions.INBOUND_FAILURE.body";
        String k1 = String.format(SOLUTION_KEY_FORMAT, hashValue);
        String redisResourceKeyData = "{\"isProtected\":false,\"localizedValues\":[{\"language\":\"en-US\",\"value\":\"{{xttLinkActionsB2bMessageSentByApplication.[0].to.data.applicationDisplayName}} encountered an error trying to deliver a B2B Message you sent: \\\"{{data.b2bTransactionInformation.b2bTransactionResponse.errorResponse.errorMessageText}}\\\"\\n\\n{{#if 0}}Link Action name : {{Link_Action_Name}}{{/if}}B2B Connection Name: {{xttLinkActionsB2bMessageExchangedByB2bConnection.[0].to.data.connectionName}}{{#if 0}}B2B Connection Type: {{xttLinkActionsB2bMessageExchangedByB2bConnection.[0].to.data.connectionType}}{{/if}}\\nMessage type: {{#if xttLinkActionsB2bMessageRelatesToB2bTransactionTypeMaster.[0].to.data.displayName}}{{xttLinkActionsB2bMessageRelatesToB2bTransactionTypeMaster.[0].to.data.displayName}}{{else}}{{xttLinkActionsB2bMessageRelatesToB2bTransactionTypeMaster.[0].to.data.b2bTransactionTypeName}}{{/if}}\\nMessage recipient: {{#if xttLinkActionsB2bMessageRecipientNetworkNode.[0].to.data.name}}{{xttLinkActionsB2bMessageRecipientNetworkNode.[0].to.data.name}}{{else}}unknown{{/if}}\\nMessage sent on: {{now}}\\n\\nPlease use link below to view the failed transaction\"}],\"resourceKey\":\"i18n.solution.template.xtt-link-actions.INBOUND_FAILURE.body.i18n\",\"defaultLanguage\":\"en-US\",\"resourceType\":\"text/plain\"}";
        String lang = EN_LANG;

        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(hashValue, redisResourceKeyData));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testConditionalMessageHubTemplate";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> {
                            var translation = x.getString(k1);
                            assertNotNull(translation);
                            assertFalse(translation.contains("{{"));
                            assertTrue(translation.contains("Message type: ARTEMIS_B2B_SAMPLE"));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .await()
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguageKeysOnlyTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String lang1 = "de";
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testInvalidIETFLanguageKeyV2() {
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, "xyz",
                DATASPACE, ignoreSolutionIdLookupException, dnpContext.transport().events(), USER_TOKEN_LANGUAGE_DE, USER_TOKEN_LOCALE_DE);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        String v3 = "Hallo apt";
        String v4 = "Tschüss apt";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.LocalizedValueTypeDefinition localizedValueTypeDefinitionv1
                = constructLocalizedValuesV2(v1, EN_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValuesV2(v3, DE_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValuesV2(v2, EN_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = constructLocalizedValuesV2(v4, DE_LANG);
        List<com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1, localizedValueTypeDefinitionv2);
        List<com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List
                .of(localizedValueTypeDefinitionv3, localizedValueTypeDefinitionv4);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data1 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2.Data()
                .withDefaultLanguage(DE_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data2 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2.Data()
                .withDefaultLanguage(DE_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, io.vertx.core.json.Json.encode(data1),
                        detailedKey2, io.vertx.core.json.Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testInvalidIETFLanguageKey";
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "fr";
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testConditionalHelperTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey3 + "1");
        String v1 = "aptBusinessObjectId: Minor Incident is due to be closed in 24 days";
        String v2 = "aptBusinessObjectId: Minor Incident is due to be closed in 1 day";
        String lang1 = "fr";
        String t1 = "{{aptBusinessObjectId}}: {{processSummary}} is due to be closed in {{numberOfDays}} "
                + "{{#gt numberOfDays 1}}days{{else}}day{{/gt}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testConditionalHelperTranslateSuccess";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> {
                            assertEquals(x.getString(k1), v1);
                            assertEquals(x.getString(k2), v2);
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocaleV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "fr";
        String t1 =  "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocale";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        Map<String, Object> defaultPayload = Maps.newHashMap();
        defaultPayload.put("locale", Locale.getDefault().toString());
        defaultPayload.put("unitPrice", 1.63);
        String expectedValue = Try.of(() -> handleBars.compileInline(t1))
                .mapTry(template -> template.apply(defaultPayload)).orElse(t1);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(x.getString(k1), expectedValue))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testPayloadSubstitutionTranslateFailureV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is {{BADSTRINGnumberFormat unitPrice \"currency\" locale}}";
        String lang1 = "fr";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(v1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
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
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testSolutionIdPayloadSubstitutionTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey4);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "fr";
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testAppNamePayloadSubstitutionTranslateSuccessV2() {
        String k1 = String.format(APP_KEY_FORMAT, "apt" , detailedKey3);
        String k2 = String.format(APP_KEY_FORMAT, "mdm" , detailedKey3);
        String k3 = String.format(APP_KEY_FORMAT, "test-app" , detailedKey3);
        String v1 = "APT Your total is 1,63 \u20AC";
        String v2 = "MDM Your total is 1,63 \u20AC";
        String v3 = "Test-app Your total is 1,63 \u20AC";
        String lang1 = "fr";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(v1, lang1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValuesV2(v2, lang1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValuesV2(v3, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv3 = List.of(localizedValueTypeDefinitionv3);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv2);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data3 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv3);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data1)));
        Single<Map<String, String>> allKeysAndValues2 =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data2)));
        Single<Map<String, String>> allKeysAndValues3 =
                Single.fromCallable(() -> Map.of(detailedKey3, io.vertx.core.json.Json.encode(data3)));
        when(SolutionIdCache.getSolutionId("apt", PROMETHEUS, StringUtils.EMPTY, DATASPACE,
                dnpContext.transport().events(), contextLogger,
                ignoreSolutionIdLookupException))
                .thenReturn(Single.just("rootSolution"));
        when(SolutionIdCache.getSolutionId("mdm", PROMETHEUS, StringUtils.EMPTY, DATASPACE,
                dnpContext.transport().events(), contextLogger,
                ignoreSolutionIdLookupException))
                .thenReturn(Single.just("rootSolution2"));
        when(SolutionIdCache.getSolutionId("test-app", PROMETHEUS, StringUtils.EMPTY, DATASPACE,
                dnpContext.transport().events(), contextLogger,
                ignoreSolutionIdLookupException))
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testBasicTranslateOperations() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt";
        String v2 = "bye apt";
        initTranslateTests(v1, v2, "Hallo apt", "Tschüss apt");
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
                .awaitCount(1)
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testMissingLanguageKeyAndMissingDefault() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String v1 = "hello apt";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, EN_LANG, false);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, io.vertx.core.json.Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testMissingLanguageKeyAndMissingDefault";
        JsTestEntity jsEntity = createEntity(dnpContextJs, funcName);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(k1, x.getString(k1)))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }
    @Test
    public void testMissingLanguageKey() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTests(v1, v2, "Hallo apt", "Tschüss apt");
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testMissingLanguageKey";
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testEmptyLanguageKey() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTests(v1, v2, "Hallo apt", "Tschüss apt");
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testEmptyLanguageKey";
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testPayloadSubstitutionSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "Hello libsdk - apt";
        String v2 = "bye 1244 - apt";
        initTranslateTests("Hello {{name}} - apt", "bye {{ID}} - apt", "Hallo {{name}} - apt", "Tschüss {{ID}} - apt");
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testPayloadSubstitutionNull() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt";
        String v2 = "bye apt";
        initTranslateTests(v1, v2, "Hallo apt", "Tschüss apt");
        final String message = "getValue";
        HelloRequest request = new HelloRequest(message);
        final String funcName = "testPayloadSubstitutionNull";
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguageKeysOnlyTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String lang1 = "de";
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(t1, lang1, true);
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testInvalidIETFLanguageKey() {
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, "xyz",
                DATASPACE, ignoreSolutionIdLookupException, dnpContext.transport().events(), USER_TOKEN_LANGUAGE_DE, USER_TOKEN_LOCALE_DE);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        String v3 = "Hallo apt";
        String v4 = "Tschüss apt";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, EN_LANG, false);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValues(v3, DE_LANG, true);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValues(v2, EN_LANG, false);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = constructLocalizedValues(v4, DE_LANG, true);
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
        final String funcName = "testInvalidIETFLanguageKey";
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "fr";
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(t1, lang1, true);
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
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocale() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "fr";
        String t1 =  "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(t1, lang1,true);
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
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        Map<String, Object> defaultPayload = Maps.newHashMap();
        defaultPayload.put("locale", Locale.getDefault().toString());
        defaultPayload.put("unitPrice", 1.63);
        String expectedValue = Try.of(() -> handleBars.compileInline(t1))
                .mapTry(template -> template.apply(defaultPayload)).orElse(t1);
        asyncExecute(request, jsEntity)
                .doOnSuccess(res -> JsonObject.fromJson(res)
                        .onSuccess(x -> assertEquals(x.getString(k1), expectedValue))
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testPayloadSubstitutionTranslateFailure() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is {{BADSTRINGnumberFormat unitPrice \"currency\" locale}}";
        String lang1 = "fr";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, lang1,true);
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
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testSolutionIdPayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey4);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "fr";
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(t1, lang1, true);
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
                .awaitCount(1)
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
        String lang1 = "fr";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, lang1, true);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValues(v2, lang1, true);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValues(v3, lang1, true);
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
        when(SolutionIdCache.getSolutionId("apt", PROMETHEUS, StringUtils.EMPTY, DATASPACE,
                dnpContext.transport().events(), contextLogger, ignoreSolutionIdLookupException))
                .thenReturn(Single.just("rootSolution"));
        when(SolutionIdCache.getSolutionId("mdm", PROMETHEUS, StringUtils.EMPTY, DATASPACE,
                dnpContext.transport().events(), contextLogger, ignoreSolutionIdLookupException))
                .thenReturn(Single.just("rootSolution2"));
        when(SolutionIdCache.getSolutionId("test-app", PROMETHEUS, StringUtils.EMPTY, DATASPACE,
                dnpContext.transport().events(), contextLogger, ignoreSolutionIdLookupException))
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
                .awaitCount(1)
                .assertNoErrors();
    }

    private Single<String> asyncExecute(HelloRequest request, JsTestEntity jsTestEntity) {
        String event = Json.encode(request).orElse("");
        return jsTestEntity.asyncExecute(event);
    }
}
