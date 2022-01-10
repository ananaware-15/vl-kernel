package com.tracelink.dnp.sdk.context.translate;

import com.github.jknack.handlebars.internal.lang3.LocaleUtils;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.redisclient.exception.TLRedisClientException;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.junit.Assert;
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

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({RedisClientHolder.class})
public class TranslateClientJavaImplTest extends JavaTestBase {
    private static final String PROMETHEUS = "00000000-0000-0000-0000-000000000000";
    private TranslateClient translateClient;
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
        translateClient = new TranslateClientImpl(dnpContextBuilder, "xyz",
                dnpContext.transport().events(), "en_US", "en-US");
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
    }

    @Test
    public void testBasicTranslateOperationSuccess() {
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
                Single.fromCallable(() -> Map.of(detailedKey1, Json.encode(data1),
                        detailedKey2, Json.encode(data2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate(new String[]{k1,
                k2});
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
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

        Map<String, Object> payload = new HashMap<>();
        payload.put("name", "libsdk");
        payload.put("ID", 1244);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Hello {{name}} - apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv2 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Hallo {{name}} - apt")
                .withLanguage("de")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv3 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("bye {{ID}} - apt")
                .withLanguage("en-US")
                .withIsRef(false);

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv4 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Tschüss {{ID}} - apt")
                .withLanguage("de")
                .withIsRef(false);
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

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate(payload, k1, k2);
        Assert.assertEquals(v1, translateResult.get(k1));
        Assert.assertEquals(v2, translateResult.get(k2));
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
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate(lang1, new String[]{k1});
        Assert.assertEquals(v1, translateResult.get(k1));
    }


    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "English";
        Double unitPrice = 1.63;

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Your total is {{numberFormat unitPrice \"currency\" locale}}")
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate(lang1,"de_DE",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));
    }

    @Test
    public void testLocaleAndLanguagePayloadSubstitutionTranslateIncorrectLocale() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String v1 = "Your total is $1.63";
        String lang1 = "English";
        Double unitPrice = 1.63;

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Your total is {{numberFormat unitPrice \"currency\" locale}}")
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate(lang1,"en-GBB",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));
    }

    @Test
    public void testPayloadSubstitutionTranslateFailure() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey3);
        String lang1 = "English";
        String v1 = "Your total is {{BADSTRINGnumberFormat unitPrice \"currency\" locale}}";
        Double unitPrice = 1.63;

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue(v1)
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));

        Map<String, String> translateResult = dnpContext.translate().translate(lang1,"en-GB",
                    Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1, translateResult.get(k1));

    }

    @Test
    public void testSolutionIdPayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(SOLUTION_KEY_FORMAT, detailedKey4);
        String v1 = "Your total is 1,63 \u20AC";
        String lang1 = "English";
        Double unitPrice = 1.63;

        LocalizedValueTypeDefinition localizedValueTypeDefinitionv1 = new LocalizedValueTypeDefinition()
                .withRequestIdentifier("")
                .withIsDefault(true)
                .withValue("Your total is {{numberFormat unitPrice \"currency\" locale}}")
                .withLanguage(lang1)
                .withIsRef(false);

        List<LocalizedValueTypeDefinition> localizedValueTypeDefinitionsv1 = List.of(localizedValueTypeDefinitionv1);
        Data data1 = new Data().withLocalizedValues(localizedValueTypeDefinitionsv1);
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of(detailedKey4, Json.encode(data1)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue("RESOURCE_TABLE:{solution1}", List.of(detailedKey4));

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate("solution1",
                lang1,"de-DE",
                Map.of("unitPrice", unitPrice), k1);
        Assert.assertEquals(v1,translateResult.get(k1));
    }

    @Test
    public void testAppNamePayloadSubstitutionTranslateSuccess() {
        String k1 = String.format(APP_KEY_FORMAT, "apt" , detailedKey3);
        String k2 = String.format(APP_KEY_FORMAT, "mdm" , detailedKey3);
        String k3 = String.format(APP_KEY_FORMAT, "test-app" , detailedKey3);
        String expected_v1 = "APT Your total is 1,63 \u20AC";
        String expected_v2 = "MDM Your total is 1,63 \u20AC";
        String expected_v3 = "Test-app Your total is 1,63 \u20AC";
        String v1 = "APT Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String v2 = "MDM Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String v3 = "Test-app Your total is {{numberFormat unitPrice \"currency\" locale}}";
        String lang1 = "English";
        Double unitPrice = 1.63;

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
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data1)));
        Single<Map<String, String>> allKeysAndValues2 =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data2)));
        Single<Map<String, String>> allKeysAndValues3 =
                Single.fromCallable(() -> Map.of(detailedKey3, Json.encode(data3)));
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

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate("solution1",
                lang1,"fr-FR",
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
}