package com.tracelink.dnp.sdk;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.generic.DnpEventProcessorGeneric;
import com.tracelink.dnp.sdk.handlers.events.generic.GenericEventHandlerRx;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.sdk.networkadminclient.SolutionIdCache;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.Schedulers;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.MeterRegistry;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.Context;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.collections4.ListUtils;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({BackendRegistries.class, DnpContextRxImpl.class, SMClientRxFactory.class, Schedulers.class,
                 SolutionIdCache.class})
public class DefaultEventHandlerRegistrantTest {

    @Mock
    private ContextLogger logger;
    private ModuleContext moduleContext;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + DefaultEventHandlerRegistrantTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        System.setProperty("local", "true");
        System.setProperty("disableRouting", "true");

        PowerMockito.mockStatic(SolutionIdCache.class);
        String solutionId = "xyz";
        PowerMockito.when(SolutionIdCache.getSolutionId(any(), any(), any(), any(EventClientRx.class),
                                                        any(ContextLogger.class)))
                    .thenReturn(Single.just(solutionId));
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + DefaultEventHandlerRegistrantTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        MeterRegistry registry = PowerMockito.mock(MeterRegistry.class);
        PowerMockito.mockStatic(BackendRegistries.class);
        PowerMockito.when(BackendRegistries.getDefaultNow()).thenReturn(registry);

        ContextTestHelper.mockAWSClientRx();
        ContextTestHelper.mockSecretClientRx();

        logger = PowerMockito.mock(ContextLogger.class);
        moduleContext = ModuleContext.builder()
                .withDeployedAt(".")
                .withConfigMap(Maps.newHashMap())
                .build();
    }

    @Test
    public void testRegisterHandlers() {
        io.vertx.core.Vertx vertx = io.vertx.core.Vertx.vertx();
        Context context = PowerMockito.mock(Context.class);

        TLApplicationVerticle vertical = new TLApplicationVerticle();
        vertical.init(vertx, context);

        io.vertx.core.json.JsonObject verticleConfig = new io.vertx.core.json.JsonObject();

        Whitebox.setInternalState(vertical, "config", verticleConfig);
        Whitebox.setInternalState(vertical, "baseLogger", logger);
        Whitebox.setInternalState(vertical, "moduleContext", moduleContext);
        Whitebox.setInternalState(vertical, "vaultKeyLoader", PowerMockito.mock(VaultKeyLoader.class));
        Whitebox.setInternalState(vertical, "opaClient", PowerMockito.mock(TLOpaClient.class));
        Whitebox.setInternalState(vertical, "policyLoader", PowerMockito.mock(TLPolicyLoader.class));
        Whitebox.setInternalState(vertical, "pipelineManagerRegistry", new MPFMessagePipelineManagerRegistry());
        Whitebox.setInternalState(vertical, "messageHandlerRegistry", new TLMessageHandlerRegistry());
        setupThreading(vertical);

        // Setup DnpAppVert with one data object
        var delegateDnp = new DnpApplicationVerticleDelegate(vertical);
        Whitebox.setInternalState(delegateDnp,
                "appModuleHolders",
                mockAppModules("dnp:dnpFoo:v1"));

        // Setup event processors for all but create and read
        List<TLEventProcessor> dnpProcessors = mockEventProcessors("dnp:dnpFoo:v1",
                EventUtils.DataObjectEventType.UPDATE, EventUtils.DataObjectEventType.DELETE,
                EventUtils.DataObjectEventType.QUERY, EventUtils.DataObjectEventType.BROWSE);

        Whitebox.setInternalState(delegateDnp, "eventProcessors", dnpProcessors);

        // Setup DnpRxAppVert with two data objects
        var delegateRx = new DnpApplicationVerticleDelegateRx(vertical);
        Whitebox.setInternalState(delegateRx,
                "appModuleHolders",
                mockAppModules("rx:rxFoo:v1", "rx:rxBar:v1"));

        // Setup rxFoo with all but update and delete
        List<TLEventProcessor> rxFooProcessors = mockEventProcessors("rx:rxFoo:v1",
                EventUtils.DataObjectEventType.CREATE, EventUtils.DataObjectEventType.READ,
                EventUtils.DataObjectEventType.QUERY, EventUtils.DataObjectEventType.BROWSE);

        // Setup rxBar with all but query and browse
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
                Arrays.asList(new LegacyApplicationVerticleDelegate(vertical),
                        delegateDnp,
                        delegateRx,
                        delegateJs);

        DefaultEventHandlerRegistrant registrant =
                new DefaultEventHandlerRegistrant(new JsonObject(), delegates, logger);

        registrant.registerHandlers().test().assertNoErrors();

        // Make sure the missing events were created.  Each processor is missing 2 so should be an additional 6 created
        List<TLEventProcessor> eventProcessors = Whitebox.getInternalState(delegateRx, "eventProcessors");
        assertThat(eventProcessors.size(), is(rxFooProcessors.size() + rxBarProcessors.size() + 6));

        List<DnpEventProcessorGeneric> genericProcessors = eventProcessors.stream()
                .filter(p -> p instanceof DnpEventProcessorGeneric)
                .map(DnpEventProcessorGeneric.class::cast)
                .collect(Collectors.toList());

        // Verify all of the input event names were created correctly
        assertThat(genericProcessors.size(), is(6));

        genericProcessors.forEach(proc -> {
            String input = proc.getInput();
            var typeTry = EventUtils.getEventType(input);
            assertThat("Bad input event: " + proc.getInput(), typeTry.isSuccess(), is(true));

            String dataObject = "";
            var eventType = typeTry.get();
            switch (eventType) {
                case CREATE:
                case READ:
                    dataObject = "dnp:dnpFoo:v1";
                    break;

                case UPDATE:
                case DELETE:
                    dataObject = "rx:rxFoo:v1";
                    break;

                case QUERY:
                case BROWSE:
                    dataObject = "rx:rxBar:v1";
                    break;

                default:
                    fail("Unsupported event type " + eventType);
            }

            assertThat(input, is(EventUtils.constructRequestEvent(dataObject, eventType)));

            // Ensure generated schemaId is in the correct format
            GenericEventHandlerRx handler = Whitebox.getInternalState(proc, "eventHandler");
            String generatedSchemaId = Whitebox.getInternalState(handler, "schemaId");
            assertThat(generatedSchemaId, is(EventUtils.convertDataObjectToSchemaId(dataObject)));
        });
    }

    private List<TLApplicationModuleHolder> mockAppModules(String... dataObjects) {
        TLApplicationModuleHolder holder = PowerMockito.mock(TLApplicationModuleHolder.class);
        PowerMockito.when(holder.dataObjects()).thenReturn(Sets.newHashSet(dataObjects));
        return Collections.singletonList(holder);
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
