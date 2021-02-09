package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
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

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.emptyString;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PrepareForTest({EnvironmentUtils.class})
public class CallStackUtilsTest {

    private static final String APP_NAME = "my-app";
    private static final String MODULE_NAME = "my-module";
    private ModuleContext context;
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

        context = buildContext();
        var logger = new ConsoleContextLogger(this.getClass());
        callStackUtils = new CallStackUtils(context, logger);
    }

    @Test
    public void testPushEventToCallStack() {
        // Add first event
        Pair<String, String> topic0 = Pair.of("my-event", "v2");
        HeadersInternalRequestHeaderV2 header = addEventToStack(topic0, null);

        // Add second event
        Pair<String, String> topic1 = Pair.of("my-nextEvent", "v1");
        header = addEventToStack(topic1, header);

        // Add current event
        Pair<String, String> topic2 = Pair.of("my-currentEvent", "v1");
        header = addEventToStack(topic2, header);

        // Build call stack
        List<CallStackEntry> callStack = callStackUtils.buildStack(header);
        assertThat(callStack.size(), is(2));

        // Most recent should be the previous
        CallStackEntry element = callStack.get(0);
        assertThat(element.type(), is(CallStackEntry.CallStackEntryType.EVENT));
        assertThat(element.appName(), is(APP_NAME));
        assertThat(element.eventTopic(), is(joinName(APP_NAME, topic1.getLeft(), topic1.getRight())));
        assertThat(element.messageType(), is(emptyString()));
        assertThat(element.messageService(), is(emptyString()));

        element = callStack.get(1);
        assertThat(element.type(), is(CallStackEntry.CallStackEntryType.EVENT));
        assertThat(element.appName(), is(APP_NAME));
        assertThat(element.eventTopic(), is(joinName(APP_NAME, topic0.getLeft(), topic0.getRight())));
        assertThat(element.messageType(), is(emptyString()));
        assertThat(element.messageService(), is(emptyString()));
    }

    @Test
    public void testPopEventFromCallStack() {
        // Add first event
        Pair<String, String> topic0 = Pair.of("my-event", "v2");
        HeadersInternalRequestHeaderV2 header = addEventToStack(topic0, null);

        // Add second event
        Pair<String, String> topic1 = Pair.of("my-nextEvent", "v1");
        header = addEventToStack(topic1, header);

        // Add current event
        Pair<String, String> topic2 = Pair.of("my-currentEvent", "v1");
        header = addEventToStack(topic2, header);

        // Pop current event
        callStackUtils.popEventFromCallStack(header);

        // Build call stack
        List<CallStackEntry> callStack = callStackUtils.buildStack(header);
        assertThat(callStack.size(), is(1));

        // Element should be the first event
        CallStackEntry element = callStack.get(0);
        assertThat(element.type(), is(CallStackEntry.CallStackEntryType.EVENT));
        assertThat(element.appName(), is(APP_NAME));
        assertThat(element.eventTopic(), is(joinName(APP_NAME, topic0.getLeft(), topic0.getRight())));
        assertThat(element.messageType(), is(emptyString()));
        assertThat(element.messageService(), is(emptyString()));
    }

    private ModuleContext buildContext() {
        ModuleContext context = PowerMockito.mock(ModuleContext.class);
        PowerMockito.when(context.getAppName()).thenReturn(APP_NAME);
        PowerMockito.when(context.getModuleName()).thenReturn(MODULE_NAME);
        return context;
    }

    private HeadersInternalRequestHeaderV2 addEventToStack(Pair<String, String> topicVersion,
                                                           HeadersInternalRequestHeaderV2 previousHeader) {

        HeaderContextV2 headerContext = new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName(APP_NAME)
                .withTimestamp(utcNow());

        String eventName = joinName(APP_NAME, topicVersion.getLeft(), topicVersion.getRight());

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
