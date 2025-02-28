package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({EnvironmentUtils.class})
public class CallStackUtilsTest {

    private static final String APP_NAME = "my-app";
    private static final String MODULE_NAME = "my-module";
    private CallStackUtils callStackUtils;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + CallStackUtilsTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + CallStackUtilsTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getNamespace()).thenReturn("local");

        ModuleContext context = buildContext();
        var logger = UnitTestUtils.createUnitTestLogger(this.getClass());
        callStackUtils = new CallStackUtils(context, logger);
    }

    @Test
    public void testPushEventToCallStack() {
        AtomicReference<HeadersInternalRequestHeaderV2> headerRef = new AtomicReference<>();

        // Add a bunch of events
        int size = 30;
        var topics = IntStream.range(0, size)
                .mapToObj(i -> joinName(APP_NAME, "my-event-" + i, "v" + i))
                .peek(event -> headerRef.set(addEventToStack(event, headerRef.get())))
                .collect(Collectors.toList());

        // Build call stack
        List<CallStackEntry> callStack = callStackUtils.buildStack(headerRef.get());
        assertThat(callStack.size(), is(CallStackUtils.MAX_STACK_ENTRIES - 1));

        // Stack should be in reverse order and missing the most recent
        for (int i = 0; i < callStack.size(); i++) {
            CallStackEntry entry = callStack.get(i);
            assertThat(entry.type(), is(CallStackEntry.CallStackEntryType.EVENT));
            assertThat(entry.appName(), is(APP_NAME));
            assertThat(entry.eventTopic(), is(topics.get(size - 2 - i)));
            assertThat(entry.messageType(), is(emptyString()));
            assertThat(entry.messageService(), is(emptyString()));
        }
    }

    @Test
    public void testPopEventFromCallStack() {
        AtomicReference<HeadersInternalRequestHeaderV2> headerRef = new AtomicReference<>();

        // Add a bunch of events
        int size = 30;
        var topics = IntStream.range(0, size)
                .mapToObj(i -> joinName(APP_NAME, "my-event-" + i, "v" + i))
                .peek(event -> headerRef.set(addEventToStack(event, headerRef.get())))
                .collect(Collectors.toList());

        // Pop the current event
        callStackUtils.popEventFromCallStack(headerRef.get());

        // Build call stack
        List<CallStackEntry> callStack = callStackUtils.buildStack(headerRef.get());
        assertThat(callStack.size(), is(CallStackUtils.MAX_STACK_ENTRIES - 2));

        // Stack should be in reverse order and missing the 2 most recent
        for (int i = 0; i < callStack.size(); i++) {
            CallStackEntry entry = callStack.get(i);
            assertThat(entry.type(), is(CallStackEntry.CallStackEntryType.EVENT));
            assertThat(entry.appName(), is(APP_NAME));
            assertThat(entry.eventTopic(), is(topics.get(size - 3 - i)));
            assertThat(entry.messageType(), is(emptyString()));
            assertThat(entry.messageService(), is(emptyString()));
        }
    }

    @Test
    public void testPushEventToLegacyCallStack() {
        int originalStackSize = 14;
        Map<String, Object> stack = Maps.newHashMap();
        IntStream.range(0, originalStackSize)
                .mapToObj(i -> Pair.of(String.valueOf(i), "stack-entry-" + i))
                .forEach(entry -> stack.put(entry.getLeft(), entry.getRight()));

        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withStack(stack)
                .withEventName("new-stack-event");

        callStackUtils.pushEventToCallStack(header);

        // Verify stack was truncated and new event is added to the end
        assertThat(stack.size(), is(CallStackUtils.MAX_STACK_ENTRIES));
        int expectedStart = originalStackSize - CallStackUtils.MAX_STACK_ENTRIES + 1;
        for (int i = 0; i < 9; i++) {
            String expected = "stack-entry-" + (expectedStart + i);
            assertThat(stack.get(String.valueOf(i)).toString(), is(expected));
        }
        assertThat(stack.get("9").toString(), is(containsString("new-stack-event")));
    }

    @Test
    public void testGetAppName_EventSuccess() {
        String stackEntry = "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1";
        assertThat(CallStackUtils.getAppName(stackEntry), is("solution-builder"));
    }

    @Test
    public void testGetAppName_MessageSuccess() {
        String stackEntry =
                "prod|qa-kerneltest|module-demo-kerneltest|module-demo-kerneltest:assign-testid-messageType:v1|"
                        + "module-demo-kerneltest:assign-testid-messageService";
        assertThat(CallStackUtils.getAppName(stackEntry), is("qa-kerneltest"));
    }

    @Test
    public void testGetEventTopicName_Success() {
        String stackEntry = "prod|solution-builder|solution-builder|solution-builder:import-solutionPackage:v1";
        assertThat(CallStackUtils.getEventOrMessageTopicName(stackEntry),
                is("solution-builder:import-solutionPackage:v1"));
    }

    @Test
    public void testGetMessageTopicName_Success() {
        String stackEntry =
                "prod|qa-kerneltest|module-demo-kerneltest|module-demo-kerneltest:assign-testid-messageType:v1|"
                        + "module-demo-kerneltest:assign-testid-messageService";
        assertThat(CallStackUtils.getEventOrMessageTopicName(stackEntry),
                is(
                        "module-demo-kerneltest:assign-testid-messageType:v1:"
                                + "module-demo-kerneltest:assign-testid-messageService"));
    }

    @Test
    public void testGetEventOrMessageTopicName_Failure() {
        String stackEntry = "prod|solution-builder|solution-buildersolution-builder:import-solutionPackage:v1";
        assertThat(CallStackUtils.getEventOrMessageTopicName(stackEntry),
                is(nullValue()));
    }

    private ModuleContext buildContext() {
        ModuleContext context = PowerMockito.mock(ModuleContext.class);
        PowerMockito.when(context.getApplicationName()).thenReturn(APP_NAME);
        PowerMockito.when(context.getModuleName()).thenReturn(MODULE_NAME);
        return context;
    }

    private HeadersInternalRequestHeaderV2 addEventToStack(String eventName,
                                                           HeadersInternalRequestHeaderV2 previousHeader) {

        HeaderContextV2 headerContext = new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName(APP_NAME)
                .withTimestamp(utcNow());

        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withEventName(eventName)
                .withDataspace("default")
                .withContext(headerContext)
                .withLicensePlate("XXYY")
                .withStack(previousHeader == null ? null : previousHeader.getStack());

        callStackUtils.pushEventToCallStack(header);

        return header;
    }

    private static String joinName(String... parts) {
        return String.join(":", parts);
    }
}
