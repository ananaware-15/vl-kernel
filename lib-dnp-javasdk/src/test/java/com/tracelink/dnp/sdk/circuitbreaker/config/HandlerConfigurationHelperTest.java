package com.tracelink.dnp.sdk.circuitbreaker.config;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.HandlerCircuitBreakerConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.OptOutResourceBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.ResourceCircuitBreakerType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.hamcrest.junit.MatcherAssert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class HandlerConfigurationHelperTest {

    private static final List<Class<? extends Throwable>> configureErrorClasses =
            Arrays.asList(BadRequestException.class, InternalServerErrorException.class);

    @Test
    public void testGetConfig() {
        String topic = "foo:bar:v1";

        HandlerCircuitBreakerConfigurationTypeDefinition handlerConfig =
                new HandlerCircuitBreakerConfigurationTypeDefinition()
                        .withFailureRateThreshold(20.0F)
                        .withSlowCallRateThreshold(30.0F)
                        .withMinimumNumberOfCalls(40);

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(createConfigMap(topic, handlerConfig))
                .build();

        HandlerConfigurationHelper configurationHelper = new HandlerConfigurationHelper(moduleContext);
        TLCircuitBreakerConfig breakerConfig = configurationHelper.getConfig(topic);
        assertThat(breakerConfig, is(notNullValue()));

        // Verify explicit values
        assertThat(breakerConfig.getFailureRateThreshold(), is(handlerConfig.getFailureRateThreshold()));
        assertThat(breakerConfig.getSlowCallRateThreshold(), is(handlerConfig.getSlowCallRateThreshold()));
        assertThat(breakerConfig.getMinimumNumberOfCalls(), is(handlerConfig.getMinimumNumberOfCalls()));

        List<Class<? extends Throwable>> errorClasses = Lists.newArrayList(breakerConfig.getErrorClasses());
        assertThat(errorClasses, is(configureErrorClasses));

        Set<String> expectedDependsOn = Sets.newHashSet(ResourceCircuitBreakerType.TLDB.name(),
                ResourceCircuitBreakerType.OPA.name(),
                ResourceCircuitBreakerType.REDIS.name(),
                ResourceCircuitBreakerType.KAFKA.name());
        MatcherAssert.assertThat(breakerConfig.getDependsOn(), is(expectedDependsOn));
    }

    @Test
    public void testUpdateConfig() {
        String topic = "foo:bar:v1";
        float threshold = 20.0F;

        // Initialize
        HandlerCircuitBreakerConfigurationTypeDefinition handlerConfig =
                new HandlerCircuitBreakerConfigurationTypeDefinition().withFailureRateThreshold(threshold);

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(createConfigMap(topic, handlerConfig))
                .build();

        HandlerConfigurationHelper configurationHelper = new HandlerConfigurationHelper(moduleContext);
        TLCircuitBreakerConfig breakerConfig = configurationHelper.getConfig(topic);
        assertThat(breakerConfig, is(notNullValue()));

        // Verify
        assertThat(breakerConfig.getFailureRateThreshold(), is(threshold));

        // Change config
        threshold += 10.0F;
        handlerConfig = new HandlerCircuitBreakerConfigurationTypeDefinition().withFailureRateThreshold(threshold);

        JsonObject configUpdate = JsonObject.of(createConfigMap(topic, handlerConfig));
        boolean result = configurationHelper.updateConfig(configUpdate);
        assertThat(result, is(true));

        // Verify config has updated
        breakerConfig = configurationHelper.getConfig(topic);
        assertThat(breakerConfig, is(notNullValue()));
        assertThat(breakerConfig.getFailureRateThreshold(), is(threshold));
    }

    @Test
    public void testGetConfigDefaultFromKernelConfig() {
        String topic = "foo:bar:v1";

        // Initialize
        HandlerCircuitBreakerConfigurationTypeDefinition handlerConfig =
                new HandlerCircuitBreakerConfigurationTypeDefinition()
                        .withFailureRateThreshold(20.0F)
                        .withSlowCallRateThreshold(30.0F)
                        .withMinimumNumberOfCalls(40);

        KernelConfigurationSettingsTypeDefinition kernelConfig = new KernelConfigurationSettingsTypeDefinition()
                .withDefaultHandlerCircuitBreaker(handlerConfig);

        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(Maps.newHashMap())
                .withKernelConfiguration(kernelConfig)
                .build();

        HandlerConfigurationHelper configurationHelper = new HandlerConfigurationHelper(moduleContext);
        TLCircuitBreakerConfig breakerConfig = configurationHelper.getConfig(topic);
        assertThat(breakerConfig, is(notNullValue()));

        // Verify explicit values
        assertThat(breakerConfig.getFailureRateThreshold(), is(handlerConfig.getFailureRateThreshold()));
        assertThat(breakerConfig.getSlowCallRateThreshold(), is(handlerConfig.getSlowCallRateThreshold()));
        assertThat(breakerConfig.getMinimumNumberOfCalls(), is(handlerConfig.getMinimumNumberOfCalls()));

        // Verify implicit values
        TLCircuitBreakerConfig defaultConfig = new TLCircuitBreakerConfig().withDependsAllResources();
        assertThat(breakerConfig.getSlowCallDurationThresholdMs(), is(defaultConfig.getSlowCallDurationThresholdMs()));
        assertThat(breakerConfig.getPermittedNumberOfCallsInHalfOpenState(), is(defaultConfig.getPermittedNumberOfCallsInHalfOpenState()));
        assertThat(breakerConfig.getSlidingWindowSize(), is(defaultConfig.getSlidingWindowSize()));
        assertThat(breakerConfig.getWaitDurationInOpenStateMs(), is(defaultConfig.getWaitDurationInOpenStateMs()));
        assertThat(breakerConfig.getRecordExceptions(), is(defaultConfig.getRecordExceptions()));
        assertThat(breakerConfig.getDependsOn(), is(defaultConfig.getDependsOn()));
        assertThat(breakerConfig.getMaxWaitDurationInHalfOpenStateMs(), is(defaultConfig.getMaxWaitDurationInHalfOpenStateMs()));
    }

    @Test
    public void testGetConfigDefaultNoKernelConfig() {
        String topic = "foo:bar:v1";

        // Initialize
        ModuleContext moduleContext = ModuleContext.builder()
                .withConfigMap(Maps.newHashMap())
                .build();

        HandlerConfigurationHelper configurationHelper = new HandlerConfigurationHelper(moduleContext);
        TLCircuitBreakerConfig breakerConfig = configurationHelper.getConfig(topic);
        assertThat(breakerConfig, is(notNullValue()));

        // Verify implicit values
        TLCircuitBreakerConfig defaultConfig = new TLCircuitBreakerConfig().withDependsAllResources();
        assertThat(breakerConfig.getFailureRateThreshold(), is(defaultConfig.getFailureRateThreshold()));
        assertThat(breakerConfig.getSlowCallRateThreshold(), is(defaultConfig.getSlowCallRateThreshold()));
        assertThat(breakerConfig.getMinimumNumberOfCalls(), is(defaultConfig.getMinimumNumberOfCalls()));
        assertThat(breakerConfig.getSlowCallDurationThresholdMs(), is(defaultConfig.getSlowCallDurationThresholdMs()));
        assertThat(breakerConfig.getPermittedNumberOfCallsInHalfOpenState(), is(defaultConfig.getPermittedNumberOfCallsInHalfOpenState()));
        assertThat(breakerConfig.getSlidingWindowSize(), is(defaultConfig.getSlidingWindowSize()));
        assertThat(breakerConfig.getWaitDurationInOpenStateMs(), is(defaultConfig.getWaitDurationInOpenStateMs()));
        assertThat(breakerConfig.getRecordExceptions(), is(defaultConfig.getRecordExceptions()));
        assertThat(breakerConfig.getDependsOn(), is(defaultConfig.getDependsOn()));
    }

    private Map<String, Object> createConfigMap(String topic,
                                                HandlerCircuitBreakerConfigurationTypeDefinition handlerConfig) {

        handlerConfig
                .withRecordExceptions(configureErrorClasses.stream().map(Class::getName).collect(Collectors.toList()))
                .withOptOutResourceBreakers(Arrays.asList(
                        OptOutResourceBreaker.S_3,
                        OptOutResourceBreaker.ELASTICSEARCH));

        Map<String, Object> handlerConfigMap = Json.convertValue(handlerConfig, TypeReferences.MAP_STRING_OBJECT).get();

        Map<String, Object> cbConfigMap = Maps.newHashMap();
        cbConfigMap.put(topic, handlerConfigMap);

        Map<String, Object> configMap = Maps.newHashMap();
        configMap.put(HandlerConfigurationHelper.CFG_KEY, cbConfigMap);

        return configMap;
    }
}
