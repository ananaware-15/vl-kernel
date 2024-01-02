package com.tracelink.dnp.sdk;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.worldview.common.AwsHub;
import com.tracelink.dnp.sdk.graal.ContextPoolConductor;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.DnpEventProcessorGeneric;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.module.TLApplicationModuleHelper;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Context;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.collections4.ListUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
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

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({BackendRegistries.class, DnpContextRxImpl.class, SMClientRxFactory.class, Schedulers.class,
                 SolutionIdCache.class, AwsHub.class})
public class DefaultEventHandlerRegistrantTest extends JsTestBase {

    private ContextLogger logger;
    private ModuleContext moduleContext;
    private ModuleCircuitBreakerRegistry circuitBreakerRegistry;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DefaultEventHandlerRegistrantTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        System.setProperty("local", "true");
        System.setProperty("disableRouting", "true");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DefaultEventHandlerRegistrantTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        var client = RedisClientHolder.getInstance(vertx);
        PowerMockito.when(client.rxGetHashFieldValue(anyString(), anyString())).thenReturn(Single.just(""));

        AwsHub mockAwsHub = Mockito.mock(AwsHub.class);
        Mockito.when(mockAwsHub.createClient(anyString(), any(), any(), any(), any())).thenAnswer(inv -> {
            Class<?> clientClass = inv.getArgument(2);
            return Mockito.mock(clientClass);
        });
        PowerMockito.mockStatic(AwsHub.class);
        PowerMockito.when(AwsHub.getInstance(any(),any(),any())).thenReturn(mockAwsHub);

        ContextTestHelper.mockAWSClientRx();
        ContextTestHelper.mockSecretClientRx();

        Map<String, Object> configMap = Map.of(
                "initialOutboundDataSpace", GlobalConstants.STARTUP_DATASPACE,
                "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID);

        logger = UnitTestUtils.createUnitTestLogger(getClass());
        moduleContext = ModuleContext.builder()
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withModuleName(getClass().getSimpleName())
                .withDeployedAt(".")
                .withConfigMap(configMap)
                .build();

        VerticleMessenger verticleMessenger =
                VerticleMessengerBuilder.builder().withModuleContext(moduleContext).build(getClass());
        var metricRegistry = new MetricRegistry(moduleContext);
        circuitBreakerRegistry = new ModuleCircuitBreakerRegistry(moduleContext, metricRegistry, verticleMessenger);
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry,
                circuitBreakerRegistry);
    }

    @Test
    public void testRegisterHandlers() {
        Context context = PowerMockito.mock(Context.class);

        TLApplicationVerticle vertical = new TLApplicationVerticle();
        vertical.setMessageRegistries(new TLMessageHandlerRegistry());
        vertical.init(vertx.getDelegate(), context);
        vertical.rxStart().test().assertNoErrors();

        io.vertx.core.json.JsonObject verticleConfig = new io.vertx.core.json.JsonObject();

        Whitebox.setInternalState(vertical, "config", verticleConfig);
        Whitebox.setInternalState(vertical, "baseLogger", logger);
        Whitebox.setInternalState(vertical, "moduleContext", moduleContext);
        Whitebox.setInternalState(vertical, "vaultKeyLoader", TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER);
        Whitebox.setInternalState(vertical, "policyVerifier", PowerMockito.mock(PolicyVerifier.class));
        Whitebox.setInternalState(vertical, "messageHandlerRegistry", new TLMessageHandlerRegistry());

        ContextPoolConductor conductor = PowerMockito.mock(ContextPoolConductor.class);
        PowerMockito.when(conductor.getPoolForHandler(anyString())).thenAnswer(inv -> {
            String handler = (String) inv.getArguments()[0];
            return ContextPoolHelper.getGraalContextPoolForHandler(handler);
        });
        Whitebox.setInternalState(vertical, conductor, TLApplicationVerticle.class);

        setupThreading();

        // Setup DnpAppVert with one data object
        var delegateDnp = new DnpApplicationVerticleDelegate(vertical);
        Whitebox.setInternalState(delegateDnp,
                "appModules",
                mockAppModules("dnp:dnpFoo:v1"));

        // Setup event processors for UPDATE, DELETE, QUERY, BROWSE, and IDENTITY
        List<TLEventProcessor> dnpProcessors = mockEventProcessors("dnp:dnpFoo:v1",
                EventUtils.DataObjectEventType.UPDATE, EventUtils.DataObjectEventType.DELETE,
                EventUtils.DataObjectEventType.QUERY, EventUtils.DataObjectEventType.BROWSE,
                EventUtils.DataObjectEventType.IDENTITY);

        Whitebox.setInternalState(delegateDnp, "eventProcessors", dnpProcessors);

        // Setup DnpRxAppVert with two data objects
        var delegateRx = new DnpApplicationVerticleDelegateRx(vertical);
        Whitebox.setInternalState(delegateRx,
                "appModules",
                mockAppModules("rx:rxFoo:v1", "rx:rxBar:v1"));

        // Setup rxFoo with CREATE, READ, QUERY, BROWSE, and BULK_READ
        List<TLEventProcessor> rxFooProcessors = mockEventProcessors("rx:rxFoo:v1",
                EventUtils.DataObjectEventType.CREATE, EventUtils.DataObjectEventType.READ,
                EventUtils.DataObjectEventType.QUERY, EventUtils.DataObjectEventType.BROWSE,
                EventUtils.DataObjectEventType.BULK_READ);

        // Setup rxBar with CREATE, READ, UPDATE, and DELETE
        List<TLEventProcessor> rxBarProcessors = mockEventProcessors("rx:rxBar:v1",
                EventUtils.DataObjectEventType.CREATE, EventUtils.DataObjectEventType.READ,
                EventUtils.DataObjectEventType.UPDATE, EventUtils.DataObjectEventType.DELETE);

        Whitebox.setInternalState(delegateRx,
                "eventProcessors",
                ListUtils.union(rxFooProcessors, rxBarProcessors));

        // Create startup context
        Try<Maybe<TLContext>> whiteboxCreateCtx =
                Try.of(() -> Whitebox.invokeMethod(delegateRx, "createStartupContext",
                        moduleContext, new JsonObject()));

        assertThat(whiteboxCreateCtx.isSuccess(), is(true));
        whiteboxCreateCtx.get()
                .doOnSuccess(ctx -> Whitebox.setInternalState(delegateRx, "startupContext", ctx))
                .test()
                .assertNoErrors();

        var delegateJs = new DnpApplicationVerticleDelegateJs(vertical);
        Whitebox.setInternalState(delegateJs, "defaultLogger", logger);

        // Create registrant
        List<TLApplicationVerticle.InternalDelegate> delegates =
                Arrays.asList(delegateDnp,
                        delegateRx,
                        delegateJs);

        DefaultEventHandlerRegistrant registrant =
                new DefaultEventHandlerRegistrant(new JsonObject(), delegates, logger);

        registrant.registerHandlers().test().assertNoErrors();

        int genericHandlerForTwoProcessors = 2;
        int genericHandlerForOneProcessor = 1;

        // Get generic handler count. Add new generic handler types here
        int genericHandlersTotal = genericHandlerForOneProcessor + genericHandlerForOneProcessor
                + genericHandlerForOneProcessor + genericHandlerForOneProcessor + genericHandlerForOneProcessor
                + genericHandlerForOneProcessor + genericHandlerForTwoProcessors + genericHandlerForTwoProcessors;

        // Make sure the missing events generate generic handlers.
        List<TLEventProcessor> eventProcessors = Whitebox.getInternalState(delegateRx, "eventProcessors");
        assertThat(eventProcessors.size(), is(rxFooProcessors.size() + rxBarProcessors.size() + genericHandlersTotal));

        List<DnpEventProcessorGeneric> genericProcessors = eventProcessors.stream()
                .filter(p -> p instanceof DnpEventProcessorGeneric)
                .map(DnpEventProcessorGeneric.class::cast)
                .collect(Collectors.toList());

        // Verify all of the input event names were created correctly
        assertThat(genericProcessors.size(), is(genericHandlersTotal));

        genericProcessors.forEach(proc -> {
            String input = proc.getInput();
            var typeTry = EventUtils.getEventType(input);
            assertThat("Bad input event: " + proc.getInput(), typeTry.isSuccess(), is(true));

            var eventType = typeTry.get();

            var eventParts = input.split(":");

            assertEquals(3, eventParts.length);
            var part = eventParts[1].replace(eventType.prefix(), "");
            String dataObject = eventParts[0] + ":" + part + ":" + eventParts[2];

            // Ensure request event
            assertThat(input, is(EventUtils.constructRequestEvent(dataObject, eventType)));

            // Ensure generated schemaId is in the correct format
            GenericEventHandlerRx handler = Whitebox.getInternalState(proc, "eventHandler");
            String generatedSchemaId = Whitebox.getInternalState(handler, "schemaId");
            assertThat(generatedSchemaId, is(EventUtils.convertDataObjectToSchemaId(dataObject)));

            // Ensure response event
            var expectedEventResponse = eventParts[0] + ":" + eventParts[1] + "-response:" + eventParts[2];
            assertThat(expectedEventResponse, is(EventUtils.constructResponseEvent(dataObject, eventType)));
        });
    }

    private List<TLApplicationModuleHelper> mockAppModules(String... dataObjects) {
        TLApplicationModuleHolder holder = PowerMockito.mock(TLApplicationModuleHolder.class);
        PowerMockito.when(holder.dataObjects()).thenReturn(Sets.newHashSet(dataObjects));
        TLApplicationModuleHelper helper = new TLApplicationModuleHelper(moduleContext, circuitBreakerRegistry,
                holder, logger);
        return Collections.singletonList(helper);
    }

    private List<TLEventProcessor> mockEventProcessors(String dataObjects,
                                                       EventUtils.DataObjectEventType... eventTypes) {
        String[] dataParts = dataObjects.split(":");
        return Arrays.stream(eventTypes)
                .map(type -> String.join(":", dataParts[0], type.prefix() + dataParts[1], dataParts[2]))
                .map(name -> {
                    TLEventProcessor processor = PowerMockito.mock(TLEventProcessor.class);
                    PowerMockito.when(processor.getInput()).thenReturn(name);
                    return processor;
                })
                .collect(Collectors.toList());
    }
}
