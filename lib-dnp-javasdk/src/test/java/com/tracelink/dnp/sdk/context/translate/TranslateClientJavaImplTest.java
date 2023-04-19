package com.tracelink.dnp.sdk.context.translate;

import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.helper.StringHelpers;
import com.github.jknack.handlebars.internal.lang3.LocaleUtils;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdResolver;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.redisclient.exception.TLRedisClientException;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.isA;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisClientHolder.class, TranslateClientImpl.class})
public class TranslateClientJavaImplTest extends JavaTestBase {
    private static final String PROMETHEUS = "00000000-0000-0000-0000-000000000000";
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
    private static SolutionClientImpl solutionClient;


    @Before
    public void beforeEach()
            throws Exception {
        super.beforeEach();
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        solutionClient = new SolutionClientImpl("xyz",
                DATASPACE, contextLogger, ignoreSolutionIdLookupException);
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, solutionClient,
                EN_LANG, EN_LANG);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
    }

    @Test
    public void testBasicTranslateOperationSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt";
        String v2 = "bye apt";
        initTranslateTests(v1, v2, "Hallo apt", "Tschüss apt");
        Map<String, String> translateResult = dnpContext.translate().translate(new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testBasicTranslateOperationSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt";
        String v2 = "bye apt";
        initTranslateTestsV2(v1, v2, "Hallo apt", "Tschüss apt");
        Map<String, String> translateResult = dnpContext.translate().translate(new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testMissingLanguageKey() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTests(v1, v2, "Hallo apt", "Tschüss apt");
        Map<String, String> translateResult = dnpContext.translate().translate("fr", new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testMissingLanguageKeyV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTestsV2(v1, v2, "Hallo apt", "Tschüss apt");
        Map<String, String> translateResult = dnpContext.translate().translate("fr", new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testMissingLanguageKeyAndMissingDefault() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String v1 = "hello apt";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, EN_LANG, null);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate("fr", new String[]{k1});
        Assert.assertEquals(k1, translateResult.get(k1));
    }

    @Test
    public void testMissingLanguageKeyAndMissingDefaultV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String v1 = "hello apt";
        com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(v1,
                EN_LANG);
        List<com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data data1 = new com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate("fr", new String[]{k1});
        Assert.assertEquals(k1, translateResult.get(k1));
    }


    @Test
    public void testEmptyLanguageKey() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTests(v1, v2, "Hallo apt", "Tschüss apt");
        Map<String, String> translateResult = dnpContext.translate().translate("", new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testEmptyLanguageKeyV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        initTranslateTestsV2(v1, v2, "Hallo apt", "Tschüss apt");
        Map<String, String> translateResult = dnpContext.translate().translate("", new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testEmptyLanguage_TranslateWithTokenLanguage() {
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, solutionClient,
                USER_TOKEN_LANGUAGE_DE, USER_TOKEN_LOCALE_DE);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        var v3 = "Hallo apt";
        var v4 = "Tschüss apt";
        initTranslateTests(v1, v2, v3, v4);
        Map<String, String> translateResult = dnpContext.translate().translate("", new String[]{k1,
                k2});
        Assert.assertEquals(v3, translateResult.get(k1));
        Assert.assertEquals(v4, translateResult.get(k2));
    }

    @Test
    public void testEmptyLanguage_InvalidTokenLanguage_TranslateWithUSDefaultLanguage() {
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, solutionClient,
                "INVALID_LOCALE", "INVALID_LANGUAGE");
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "hello apt default";
        String v2 = "bye apt default";
        var v3 = "Hallo apt";
        var v4 = "Tschüss apt";
        initTranslateTests(v1, v2, v3, v4);
        Map<String, String> translateResult = dnpContext.translate().translate("", new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    private LocalizedValueTypeDefinition constructLocalizedValues(String v1, String language, Boolean isDefault) {
        return new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(isDefault)
                .withValue(v1)
                .withLanguage(language)
                .withIsRef(false);
    }

    private com.tracelink.dnp.pojos.resourcemanager
            .resourcev2.LocalizedValueTypeDefinition constructLocalizedValuesV2(String v1, String language) {
        return new com.tracelink.dnp.pojos.resourcemanager.resourcev2.LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withValue(v1)
                .withLanguage(language);
    }

    private void initTranslateTests(String v1, String v2, String v3, String v4) {
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, EN_LANG, true);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValues(v3, DE_LANG, false);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValues(v2, EN_LANG, true);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = constructLocalizedValues(v4, DE_LANG, false);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1,
                localizedValueTypeDefinitionv2);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv3,
                localizedValueTypeDefinitionv4);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Data data2 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    private void initTranslateTestsV2(String v1, String v2, String v3, String v4) {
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
                .withDefaultLanguage(EN_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data2 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2.Data()
                .withDefaultLanguage(EN_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv2);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
    }

    @Test
    public void testPayloadSubstitutionTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "Hello libsdk - apt";
        String v2 = "bye 1244 - apt";
        initTranslateTestsV2("Hello {{name}} - apt", "bye {{ID}} - apt", "Hallo {{name}} - apt",
                "Tschüss {{ID}} - apt");
        Map<String, Object> payload = new HashMap<>();
        payload.put("name", "libsdk");
        payload.put("ID", 1244);
        Map<String, String> translateResult = dnpContext.translate().translate(payload, k1, k2);
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testLocaleAndLanguageKeysOnlyTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String lang1 = "fr";
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data1 = new com.tracelink.dnp
                .pojos.resourcemanager.resourcev2.Data()
                .withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, new String[]{k1});
        Assert.assertEquals(v1, translateResult.get(k1));
    }


    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is 1,63 \u20AC";
        Double unitPrice = 1.63;
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, EN_LANG);
        List<com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data1 = new com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(EN_LANG, "de_DE",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));
    }


    @Test
    public void testConditionalHelperTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "aptBusinessObjectId: Minor Incident is due to be closed in 24 days";
        String v2 = "aptBusinessObjectId: Minor Incident is due to be closed in 1 day";
        Map<String, Object> payload = Map.of("aptBusinessObjectId", "aptBusinessObjectId","numberOfDays",
                24, "processSummary", "Minor Incident" );
        Map<String, Object> payload2 = Map.of("aptBusinessObjectId", "aptBusinessObjectId","numberOfDays",
                1, "processSummary", "Minor Incident" );
        String t1 = "{{aptBusinessObjectId}}: {{processSummary}} is due to be closed in {{numberOfDays}} "
                + "{{#gt numberOfDays 1}}days{{else}}day{{/gt}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, EN_LANG);
        List<com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data1 = new com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(EN_LANG, "de_DE", payload, k1);
        Map<String, String> translateResult2 = dnpContext.translate().translate(EN_LANG, "de_DE", payload2, k1);
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult2.get(k1));
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocaleV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "fr";
        Double unitPrice = 1.63;
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        Map<String, Object> defaultPayload = Maps.newHashMap();
        defaultPayload.put("locale", Locale.getDefault().toString());
        defaultPayload.put("unitPrice", 1.63);
        String expectedValue = Try.of(() -> handleBars.compileInline(t1))
                .mapTry(template -> template.apply(defaultPayload))
                .orElse(t1);
        com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1,
                lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data data1 = new com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, "en-GBB",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(expectedValue, translateResult.get(k1));
    }

    @Test
    public void testIncorrectTokenlocale() {
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, solutionClient,
                "INVALID_LOCALE", EN_LANG);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "fr";
        Double unitPrice = 1.63;
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        Map<String, Object> defaultPayload = Maps.newHashMap();
        defaultPayload.put("locale", Locale.getDefault().toString());
        defaultPayload.put("unitPrice", 1.63);
        String expectedValue = Try.of(() -> handleBars.compileInline(t1))
                .mapTry(template -> template.apply(defaultPayload))
                .orElse(t1);
        com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1,
                lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data data1 = new com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.Data().withDefaultLanguage(EN_LANG).withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, "",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(expectedValue, translateResult.get(k1));
    }

    @Test
    public void testPayloadSubstitutionTranslateFailureV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "de";
        String v1 = "Your total is {{BADSTRINGnumberFormat unitPrice \"currency\" locale}}";
        Double unitPrice = 1.63;
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(v1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager
                .resourcev2.LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data1 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2.Data()
                .withDefaultLanguage(EN_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, "en-GB",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));

    }

    @Test
    public void testSolutionIdPayloadSubstitutionTranslateSuccessV2() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey4);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "fr";
        Double unitPrice = 1.63;
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(t1, lang1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List
                .of(localizedValueTypeDefinitionv1);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data data1 = new com.tracelink.dnp.pojos
                .resourcemanager.resourcev2.Data()
                .withDefaultLanguage(EN_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey4, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue("RESOURCE_TABLE:{solution1}", List.of(detailedKey4));
        Map<String, String> translateResult = dnpContext.translate().translate("solution1",
                lang1, "de-DE",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));
    }

    @Test
    public void testAppNamePayloadSubstitutionTranslateSuccessV2() {
        String k1 = String.format(APP_KEY_FORMAT, "apt", detailedKey3);
        String k2 = String.format(APP_KEY_FORMAT, "mdm", detailedKey3);
        String k3 = String.format(APP_KEY_FORMAT, "test-app", detailedKey3);
        String expected_v1 = "APT Your total is 1,63 \u20AC";
        String expected_v2 = "MDM Your total is 1,63 \u20AC";
        String expected_v3 = "Test-app Your total is 1,63 \u20AC";
        String v1 = "APT Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String v2 = "MDM Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String v3 = "Test-app Your total is {{numberFormat unitPrice \"currency\" locale}}";
        Double unitPrice = 1.63;
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValuesV2(v1, "fr");
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = constructLocalizedValuesV2(v2, EN_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = constructLocalizedValuesV2(v3, EN_LANG);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv2 = List.of(localizedValueTypeDefinitionv2);
        List<com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv3 = List.of(localizedValueTypeDefinitionv3);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data1 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data()
                .withLocalizedValues(localizedValueTypeDefinitionsv1)
                .withDefaultLanguage(EN_LANG);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data2 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data()
                .withDefaultLanguage(EN_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv2);
        com.tracelink.dnp.pojos.resourcemanager.resourcev2
                .Data data3 = new com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data()
                .withDefaultLanguage(EN_LANG)
                .withLocalizedValues(localizedValueTypeDefinitionsv3);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        Single<Map<String, String>> allKeysAndValues2 =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data2)));
        Single<Map<String, String>> allKeysAndValues3 =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data3)));

        SolutionIdResolver mockSolutionIdResolver = Mockito.mock(SolutionIdResolver.class);
        try {
            PowerMockito.whenNew(SolutionIdResolver.class)
                    .withArguments(isA(ContextLogger.class), isA(boolean.class))
                    .thenReturn(mockSolutionIdResolver);
        } catch (Exception e) {
            e.printStackTrace();
        }

        when(mockSolutionIdResolver.getSolutionId("apt", PROMETHEUS, PROMETHEUS, DATASPACE))
                .thenReturn(Single.just("rootSolution"));
        when(mockSolutionIdResolver.getSolutionId("mdm", PROMETHEUS, PROMETHEUS, DATASPACE))
                .thenReturn(Single.just("rootSolution2"));
        when(mockSolutionIdResolver.getSolutionId("test-app", PROMETHEUS, PROMETHEUS, DATASPACE))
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
        Map<String, String> translateResult = dnpContext.translate().translate("solution1",
                "fr", "fr-FR",
                Map.of("unitPrice", unitPrice), k1, k2, k3);
        Assert.assertEquals(expected_v1, translateResult.get(k1));
        Assert.assertEquals(expected_v2, translateResult.get(k2));
        Assert.assertEquals(expected_v3, translateResult.get(k3));
    }

    @Test
    public void testBasicTranslateOperationFailureTranslation() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        doReturn(Single.error(new TLRedisClientException("Hash Does not exists")))
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate()
                .translate(new String[]{k1, k2});
        Assert.assertEquals(k1, translateResult.get(k1));
        Assert.assertEquals(k2, translateResult.get(k2));
    }

    @Test
    public void testPayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        String v1 = "Hello libsdk - apt";
        String v2 = "bye 1244 - apt";
        initTranslateTests("Hello {{name}} - apt", "bye {{ID}} - apt", "Hallo {{name}} - apt", "Tschüss {{ID}} - apt");
        Map<String, Object> payload = new HashMap<>();
        payload.put("name", "libsdk");
        payload.put("ID", 1244);
        Map<String, String> translateResult = dnpContext.translate().translate(payload, k1, k2);
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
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
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, new String[]{k1});
        Assert.assertEquals(v1, translateResult.get(k1));
    }


    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "zn";
        Double unitPrice = 1.63;
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(t1, lang1, true);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, "de_DE",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocale() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "fr";
        Double unitPrice = 1.63;
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        Map<String, Object> defaultPayload = Maps.newHashMap();
        defaultPayload.put("locale", Locale.getDefault().toString());
        defaultPayload.put("unitPrice", 1.63);
        String expectedValue = Try.of(() -> handleBars.compileInline(t1))
                .mapTry(template -> template.apply(defaultPayload))
                .orElse(t1);
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(t1, lang1, true);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, "en-GBB",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(expectedValue, translateResult.get(k1));
    }

    @Test
    public void testPayloadSubstitutionTranslateFailure() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "de";
        String v1 = "Your total is {{BADSTRINGnumberFormat unitPrice \"currency\" locale}}";
        Double unitPrice = 1.63;
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(v1, lang1, true);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, "en-GB",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));

    }

    @Test
    public void testSolutionIdPayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey4);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "fr";
        Double unitPrice = 1.63;
        String t1 = "Your total is {{numberFormat unitPrice \"currency\" locale}}";
        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = constructLocalizedValues(t1, lang1, true);
        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey4, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue("RESOURCE_TABLE:{solution1}", List.of(detailedKey4));
        Map<String, String> translateResult = dnpContext.translate().translate("solution1",
                lang1, "de-DE",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));
    }

    @Test
    public void testAppNamePayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(APP_KEY_FORMAT, "apt", detailedKey3);
        String k2 = String.format(APP_KEY_FORMAT, "mdm", detailedKey3);
        String k3 = String.format(APP_KEY_FORMAT, "test-app", detailedKey3);
        String expected_v1 = "APT Your total is 1,63 \u20AC";
        String expected_v2 = "MDM Your total is 1,63 \u20AC";
        String expected_v3 = "Test-app Your total is 1,63 \u20AC";
        String v1 = "APT Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String v2 = "MDM Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String v3 = "Test-app Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String lang1 = "fr";
        Double unitPrice = 1.63;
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
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        Single<Map<String, String>> allKeysAndValues2 =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data2)));
        Single<Map<String, String>> allKeysAndValues3 =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data3)));

        SolutionIdResolver mockSolutionIdResolver = Mockito.mock(SolutionIdResolver.class);
        try {
            PowerMockito.whenNew(SolutionIdResolver.class)
                    .withArguments(isA(ContextLogger.class), isA(boolean.class))
                    .thenReturn(mockSolutionIdResolver);
        } catch (Exception e) {
            e.printStackTrace();
        }

        when(mockSolutionIdResolver.getSolutionId("apt", PROMETHEUS, PROMETHEUS, DATASPACE))
                .thenReturn(Single.just("rootSolution"));
        when(mockSolutionIdResolver.getSolutionId("mdm", PROMETHEUS, PROMETHEUS, DATASPACE))
                .thenReturn(Single.just("rootSolution2"));
        when(mockSolutionIdResolver.getSolutionId("test-app", PROMETHEUS, PROMETHEUS, DATASPACE))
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
        Map<String, String> translateResult = dnpContext.translate().translate("solution1",
                lang1, "fr-FR",
                Map.of("unitPrice", unitPrice), k1, k2, k3);
        Assert.assertEquals(expected_v1, translateResult.get(k1));
        Assert.assertEquals(expected_v2, translateResult.get(k2));
        Assert.assertEquals(expected_v3, translateResult.get(k3));
    }

    @Test
    public void testAvailableLocales() {
        List<String> localeList = List.of("zh_CN", "zh_TW", "en_IN", "en_GB", "en_US", "fr_BE", "fr_CA", "fr_FR",
                "fr_LU", "fr_CH", "de_AT", "de_DE", "de_LU", "de_CH", "it_IT", "it_CH", "pt_BR", "pt_PT", "ru_RU",
                "es_PR", "es_ES", "es_US");
        Assert.assertTrue(localeList.stream().allMatch(locale -> LocaleUtils
                .isAvailableLocale(LocaleUtils.toLocale(locale))));
    }


    @Test
    public void testInvalidIETFLanguageKey() {
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, solutionClient
                , USER_TOKEN_LANGUAGE_DE, USER_TOKEN_LOCALE_DE);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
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
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey1);
        String k2 = String.format(SOLUTION_KEY_FORMAT, detailedKey2);
        Map<String, String> translateResult = dnpContext.translate().translate("invalid-key", new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }

    @Test
    public void testInvalidIETFLanguageKeyV2() {
        TranslateClient translateClient = new TranslateClientImpl(dnpContextBuilder, solutionClient,
                USER_TOKEN_LANGUAGE_DE, USER_TOKEN_LOCALE_DE);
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
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());
        Map<String, String> translateResult = dnpContext.translate().translate("invalid-key", new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
    }
}