package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.headers.CallStackEntry;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.mpf.message.DNPMessageHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFHeaderInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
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
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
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
        assertThat(callStack.size(), is(size - 1));

        // Stack should be in reverse order and missing the most recent
        for (int i = 0; i < callStack.size(); i++) {
            CallStackEntry entry = callStack.get(i);
            assertThat(entry.type(), is(CallStackEntry.CallStackEntryType.EVENT));
            assertThat(entry.appName(), is(APP_NAME));
            assertThat(entry.eventTopic(), is(topics.get(callStack.size() - 1 - i)));
            assertThat(entry.messageType(), is(emptyString()));
            assertThat(entry.messageService(), is(emptyString()));
        }
    }

    @Test
    public void testPushMessageToCallStack() {
        AtomicReference<MessageInternal> messageRef = new AtomicReference<>();

        // Add a bunch of messages
        int size = 30;
        var messages = IntStream.range(0, size)
                .mapToObj(i -> {
                    String msgType = joinName(APP_NAME, "my-msg-type-" + i, "v" + i);
                    String msgSvc = joinName(APP_NAME, "my-service" + i);
                    return Pair.of(msgType, msgSvc);
                })
                .peek(pair -> messageRef.set(addMessageToStack(pair, messageRef.get())))
                .collect(Collectors.toList());

        // Build call stack
        List<CallStackEntry> callStack = callStackUtils.buildStack(messageToHeader(messageRef.get()));
        assertThat(callStack.size(), is(size - 1));

        // Stack should be in reverse order and missing the most recent
        for (int i = 0; i < callStack.size(); i++) {
            int msgIdx = callStack.size() - 1 - i;
            CallStackEntry entry = callStack.get(i);
            assertThat(entry.type(), is(CallStackEntry.CallStackEntryType.MESSAGE));
            assertThat(entry.appName(), is(APP_NAME));
            assertThat(entry.eventTopic(), is(emptyString()));
            assertThat(entry.messageType(), is(messages.get(msgIdx).getLeft()));
            assertThat(entry.messageService(), is(messages.get(msgIdx).getRight()));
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
        assertThat(callStack.size(), is(size - 2));

        // Stack should be in reverse order and missing the 2 most recent
        for (int i = 0; i < callStack.size(); i++) {
            CallStackEntry entry = callStack.get(i);
            assertThat(entry.type(), is(CallStackEntry.CallStackEntryType.EVENT));
            assertThat(entry.appName(), is(APP_NAME));
            assertThat(entry.eventTopic(), is(topics.get(callStack.size() - 1 - i)));
            assertThat(entry.messageType(), is(emptyString()));
            assertThat(entry.messageService(), is(emptyString()));
        }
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
        PowerMockito.when(context.getAppName()).thenReturn(APP_NAME);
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

    private MessageInternal addMessageToStack(Pair<String, String> messageTypeService,
                                              MessageInternal previousMessage) {

        DNPMessageHeaderInternal dnpMessageHeaderInternal = new DNPMessageHeaderInternal();
        dnpMessageHeaderInternal.setStack(previousMessage == null
                ? null
                : previousMessage.getDnpMessageHeaderInternal().getStack());

        MPFHeaderInternal mpfHeaderInternal = new MPFHeaderInternal();
        mpfHeaderInternal.setInputMessageType(messageTypeService.getLeft());
        mpfHeaderInternal.setDestinationMessageService(messageTypeService.getRight());

        MessageInternal messageInternal = new MessageInternal();
        messageInternal.setDnpMessageHeaderInternal(dnpMessageHeaderInternal);
        messageInternal.setMpfHeaderInternal(mpfHeaderInternal);

        callStackUtils.pushMessageToCallStack(messageInternal, mpfHeaderInternal);

        return messageInternal;
    }

    private HeadersInternalRequestHeaderV2 messageToHeader(MessageInternal messageInternal) {
        return MessageUtils.getHeadersFromMessage(messageInternal.getDnpMessageHeaderInternal(),
                messageInternal.getMpfHeaderInternal().getInputMessageType(), context,
                "appName:messageService:appName:messageType:version");
    }

    private static String joinName(String... parts) {
        return String.join(":", parts);
    }
}
