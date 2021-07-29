package com.tracelink.dnp.sdk.context.translate;

import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.context.JavaTestBase;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.redisclient.exception.TLRedisClientException;
import io.jsonwebtoken.lang.Maps;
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
    private TranslateClient translateClient;
    private SolutionClient solutionClient;

    @Before
    public void beforeEach()
            throws Exception {
        super.beforeEach();
        PowerMockito.mockStatic(RedisClientHolder.class);
        PowerMockito.when(RedisClientHolder.getInstance(vertx))
                .thenReturn(redisClient);
        solutionClient = PowerMockito.mock(SolutionClient.class);
        when(solutionClient.id()).thenReturn("xyz");
        translateClient = new TranslateClientImpl(dnpContextBuilder, this.solutionClient);
        Whitebox.setInternalState(translateClient, "redisClient", redisClient);
        Whitebox.setInternalState(dnpContext, "translateClient", translateClient);
    }

    @Test
    public void testBasicTranslateOperationSuccess() {
        String k1 = "i8n.apt.hello.i8n";
        String k2 = "i8n.apt.bye.i8n";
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
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of("xyz.foo." + k1, Json.encode(localizedValueTypeDefinitionsv1), "xyz" +
                                ".foo." + k2,
                        Json.encode(localizedValueTypeDefinitionsv2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate(new String[]{k1, k2});
        Assert.assertEquals(translateResult.get(k1), v1);
        Assert.assertEquals(translateResult.get(k2), v2);
    }

    @Test
    public void testBasicTranslateOperationFailureTranslation() {
        String k1 = "i8n.apt.hello.i8n";
        String k2 = "i8n.apt.bye.i8n";
        doReturn(Single.error(new TLRedisClientException("Hash Does not exists")))
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        Map<String, String> translateResult = dnpContext.translate().translate(new String[]{k1, k2});
        Assert.assertEquals(translateResult.get(k1), k1);
        Assert.assertEquals(translateResult.get(k2), k2);
    }

    @Test
    public void testPayloadSubstitutionTranslateSuccess() {
        String k1 = "i8n.apt.hello.i8n";
        String k2 = "i8n.apt.bye.i8n";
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
        Single<Map<String, String>> allKeysAndValues =
                Single.fromCallable(() -> Map.of("xyz.foo." + k1, Json.encode(localizedValueTypeDefinitionsv1), "xyz" +
                                ".foo." + k2,
                        Json.encode(localizedValueTypeDefinitionsv2)));
        doReturn(allKeysAndValues)
                .when(redisClient).rxGetMultiHashFieldValue(anyString(), anyList());

        System.out.println(Json.encode(dnpContextBuilder.getHeader()));
        Map<String, String> translateResult = dnpContext.translate().translate(payload, k1, k2);
        Assert.assertEquals(translateResult.get(k1), v1);
        Assert.assertEquals(translateResult.get(k2), v2);
    }
}