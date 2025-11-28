package com.tracelink.dnp.sdk.handlers;

import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;

public class DnpBaseProcessorTest {

    private static final String TOPIC = "b2b-transaction-processor:inbound-transaction-decider-messageService:*";
    private static ModuleContext moduleContext;
    private static JsonObject moduleConfig;
    private DnpBaseProcessor dnpBaseProcessor;

    @BeforeClass
    public static void beforeAll() {
        String configJson = ResourceUtils.loadResource("/handlers/dnpBaseProcessor/moduleConfig.json", DnpBaseProcessorTest.class);
        Map<String, Object> config = Json.decodeValue(configJson, TypeReferences.MAP_STRING_OBJECT).get();
        moduleContext = ModuleContext.builder()
                .withAppName(DnpBaseProcessorTest.class.getName())
                .withApplicationId(uuid())
                .withModuleName(DnpBaseProcessorTest.class.getSimpleName())
                .withConfigMap(config)
                .build();
        moduleConfig = JsonObject.of(config);
    }

    @Before
    public void beforeEach() {
        dnpBaseProcessor = new DnpBaseProcessor(moduleContext, moduleConfig, "123456");
    }

    @SuppressWarnings("unchecked")
    @Test
    public void testSetBusinessContextLog() {
        List<String> uniqueRuleNames = getLoggingConfigRules()
                .map(BusinessContextConfiguration.Rule::getName)
                .distinct()
                .collect(Collectors.toList());

        ContextLogger logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        String payloadJson = ResourceUtils.loadResource("/handlers/dnpBaseProcessor/payload.json", getClass());
        TLJsonObject payload = TLJsonObject.tlFromJson(payloadJson).get();
        dnpBaseProcessor.setBusinessContextLog(logger, TOPIC, payload);

        ArgumentCaptor<Map<String, String>> argumentCaptor = ArgumentCaptor.forClass(Map.class);
        Mockito.verify(logger).addBusinessContext(argumentCaptor.capture());
        assertThat(argumentCaptor.getValue().size(), is(uniqueRuleNames.size()));
    }

    @Test
    public void testGetLogConfig() {
        List<BusinessContextConfiguration.Rule> rules = getLoggingConfigRules()
                .collect(Collectors.toList());

        List<BusinessContextConfiguration.Rule> logConfigRules = dnpBaseProcessor.getLogConfig(TOPIC);
        assertThat(logConfigRules, is(notNullValue()));
        assertThat(logConfigRules.size(), is(rules.size()));
    }

    @Test
    public void testOnConfigChange() {
        BusinessContextConfiguration origBusinessContextCfg = dnpBaseProcessor.businessContextCfg;
        JsonObject origBusinessCfg = JsonObject.mapFrom(origBusinessContextCfg).get();

        JsonObject newConfig = JsonObject.of(moduleConfig.getMap());
        var firstConfigRule = newConfig.getJsonObject("logging")
                .getJsonObject("businessContext")
                .getJsonArray(TOPIC)
                .getJsonObject(0);
        firstConfigRule.put("name", "new-name");

        dnpBaseProcessor.onConfigChange(newConfig)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        BusinessContextConfiguration newBusinessContextCfg = dnpBaseProcessor.businessContextCfg;
        assertThat(newBusinessContextCfg, is(notNullValue()));
        assertThat(newBusinessContextCfg.get(TOPIC).get(0).getName(), is("new-name"));

        JsonObject newBusinessCfg = JsonObject.mapFrom(newBusinessContextCfg).get();
        assertThat(origBusinessCfg.equals(newBusinessCfg), is(false));

        JsonObject newModuleConfig = dnpBaseProcessor.moduleConfig;
        assertThat(newModuleConfig, is(newConfig));
    }

    private static Stream<BusinessContextConfiguration.Rule> getLoggingConfigRules() {
        return moduleConfig.getJsonObject("logging")
                .getJsonObject("businessContext")
                .getJsonArray(TOPIC)
                .stream()
                .map(JsonObject.class::cast)
                .map(obj -> obj.mapTo(BusinessContextConfiguration.Rule.class).get());
    }
}