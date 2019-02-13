package com.tracelink.tde.sdk.events;

import com.github.fge.jsonschema.core.exceptions.ProcessingException;
import com.google.common.collect.Lists;
import com.hazelcast.nio.Disposable;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLObject;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.exceptions.HandlerException;
import com.tracelink.tde.sdk.functional.Try;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Date;
import java.util.NoSuchElementException;
import java.util.UUID;

import static java.lang.String.format;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.verify;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore("javax.management.*")
@PrepareForTest()
public class TLEventProcessorTest {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(format("**** Begin Test %s", TLEventProcessorTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(format("**** End Test %s", TLEventProcessorTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    public static class TLEventHandlerBad extends TLEventHandler<TLObject, TLObject> {

        @Override
        public TLObject processEvent(Context context, TLObject tlObject) throws HttpCodedException {
            return null;
        }
    }

    @TLHandler(
            input = "foo:bar:v1",
            output = "foo:bar-response:v1"
    )
    public static class TLEventHandlerGood extends TLEventHandler<TLObject, TLObject> {

        @Override
        public TLObject processEvent(Context context, TLObject tlObject) throws HttpCodedException {
            return null;
        }
    }

    @Test
    public void testGetAnnotationInformationFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerBad badHandler = new TLEventHandlerBad();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, badHandler);

        assertNotNull("Processor must have been created.", processor);

        // Test private method
        Try<Try<String>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getAnnotationInformation"));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());

        Try<String> result = whiteBoxResult.get();
        assertTrue("Annotation processing should have failed", result.isFailure());
        assertTrue("Should through an IllegalArgumentException",
                result.getCause() instanceof IllegalArgumentException);
        assertTrue("Should contain 'no annotation' error message.",
                result.getCause().getMessage().toLowerCase().contains("no annotation"));
    }

    @Test
    public void testGetAnnotationInformationSuccess() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        // Test private method
        Try<Try<String>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getAnnotationInformation"));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());

        Try<String> result = whiteBoxResult.get();
        assertTrue("Annotation processing should have succeeded", result.isSuccess());
        assertTrue("Should have input 'foo:bar:v1'", result.get().equalsIgnoreCase("foo:bar:v1"));
    }

    @Test
    public void testHandleErrorSuccess() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        //Create the captor that will capture the String passed in input to the mock object
        ArgumentCaptor<String> argumentCaptor = ArgumentCaptor.forClass(String.class);

        HandlerReturn handlerReturn = new HandlerReturn(event, "testHandler",
                Lists.newArrayList(new IllegalArgumentException("TestErr1")),
                "Handler Failed", HandlerErrorCode._400_BAD_REQUEST.toString());
        HandlerException handlerException = new HandlerException(handlerReturn);

        // Test private method
        Try<Try<HandlerException>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "handleError", handlerException));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Try<HandlerException> result = whiteBoxResult.get();
        assertTrue("Handler processing should have succeeded", result.isSuccess());
        assertTrue("Returned exception should be handler exception", result.get() instanceof HandlerException);

        verify(event).reply(argumentCaptor.capture());
        assertEquals("Reply message should match expected", "Handler Failed", argumentCaptor.getValue());

        HandlerException returnedException = result.get();

        assertEquals("Error code changed", HandlerErrorCode._400_BAD_REQUEST.toString(), returnedException.getErrorCode());
        assertEquals("Handler name changed", "testHandler", returnedException.getHandlerName());
        assertEquals("Response Message changed", "Handler Failed", returnedException.getResponseMsg());
        assertEquals("Incorrect number of errors", 1, returnedException.getErrors().size());
        assertTrue("Incorrect error type", returnedException.getErrors().get(0) instanceof IllegalArgumentException);
        assertEquals("Incorrect error message", "TestErr1", returnedException.getErrors().get(0).getMessage());
    }

    @Test
    public void testHandleErrorFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        // Test private method
        Try<Try<HandlerException>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "handleError", new IllegalArgumentException("TestErr1")));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Try<HandlerException> result = whiteBoxResult.get();

        assertTrue("Handler processing should have failed", result.isFailure());
        assertTrue("Returned exception should be no such element exception", result.getCause() instanceof NoSuchElementException);
    }

    @Test
    public void testHandleErrorNullInputFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        // Test private method
        Try<Try<HandlerException>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "handleError", null));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Try<HandlerException> result = whiteBoxResult.get();

        assertTrue("Handler processing should have failed", result.isFailure());
        assertTrue("Returned exception should be illegal arg exception", result.getCause() instanceof IllegalArgumentException);
    }

    @Test
    public void testGetHeadersSuccess() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        // Create dummy header
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("demo:hello-request:v1")
                .withEventVersion("v1")
                .withLicensePlate("XXYY")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);

        // Test private method
        Try<Try<HeadersInternalRequestHeaderV1>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getHeaders", event));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Try<HeadersInternalRequestHeaderV1> result = whiteBoxResult.get();
        assertTrue("Handler processing should have succeeded", result.isSuccess());
        assertTrue("Returned data type should be Header", result.get() instanceof HeadersInternalRequestHeaderV1);

        HeadersInternalRequestHeaderV1 retHeader = result.get();

        assertEquals("Topic changed", "demo:hello-request:v1", retHeader.getEventName());
        assertEquals("Event ID changed", eventId, retHeader.getContext().getEventId());
    }

    @Test
    public void testGetHeadersMissingHeaderJsonFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        // Create dummy header
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();
        HeaderContextV1 contextV1 = new HeaderContextV1();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        header.withEventName("demo:hello-request:v1")
                .withEventVersion("v1")
                .withContext(contextV1);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("incorrectFieldName", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);

        // Test private method
        Try<Try<HeadersInternalRequestHeaderV1>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getHeaders", event));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Try<HeadersInternalRequestHeaderV1> result = whiteBoxResult.get();
        assertTrue("Handler processing should have failed", result.isFailure());
        assertTrue(format("Returned data type should be NoSuchElementException [%s]",
                result.getCause().getClass().getSimpleName()),
                result.getCause() instanceof NoSuchElementException);
    }

    @Test
    public void testGetHeadersBadHeaderJsonFailure() {
        Vertx vertx = mock(Vertx.class);
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        // Create dummy header
        HeaderContextV1 contextV1 = new HeaderContextV1();

        String eventId = UUID.randomUUID().toString();
        contextV1.withAuthzToken("Authz")
                .withEventId(eventId)
                .withOwnerId(UUID.randomUUID().toString())
                .withPublisher(UUID.randomUUID().toString())
                .withTimestamp(new Date().getTime());

        String headerStr = Json.encode(contextV1);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add("headerJson", headerStr);

        assertNotNull("Processor must have been created.", processor);

        Message<String> event = mock(Message.class);
        when(event.headers()).thenReturn(headerMap);

        // Test private method
        Try<Try<HeadersInternalRequestHeaderV1>> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "getHeaders", event));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        Try<HeadersInternalRequestHeaderV1> result = whiteBoxResult.get();
        assertTrue("Handler processing should have failed", result.isFailure());
        assertTrue(format("Returned data type should be NoSuchElementException [%s]",
                result.getCause().getClass().getSimpleName()),
                result.getCause() instanceof ProcessingException);
    }

    @Test
    public void testCreateErrorSuccess() {
        Vertx vertx = Vertx.vertx();
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        Try<Disposable> registerRet = processor.register();

        assertTrue("Register must succeed", registerRet.isSuccess());

        Message<String> event = mock(Message.class);


        // Test private method
        Try<HandlerException> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "createError",
                        HandlerErrorCode._400_BAD_REQUEST.toString(),
                        new IllegalArgumentException("TestException"),
                        event));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        HandlerException result = whiteBoxResult.get();
        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", HandlerErrorCode._400_BAD_REQUEST.toString(),
                result.getErrorCode());

        assertEquals("Should have 1 error", 1, result.getErrors().size());
        assertEquals("Error Message Should Match", "TestException",
                result.getErrors().get(0).getMessage());

    }

    @Test
    public void testCreateErrorNullArgFailure() {
        Vertx vertx = Vertx.vertx();
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        Try<Disposable> registerRet = processor.register();

        assertTrue("Register must succeed", registerRet.isSuccess());

        Message<String> event = mock(Message.class);


        // Test private method
        Try<HandlerException> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "createError",
                        (String) null,
                        new IllegalArgumentException("TestException"),
                        event));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        HandlerException result = whiteBoxResult.get();
        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", HandlerErrorCode._500_INTERNAL_SERVER_ERROR.toString(),
                result.getErrorCode());

        assertEquals("Should have 2 error", 2, result.getErrors().size());
    }

    @Test
    public void testCreateErrorNoStackSuccess() {
        Vertx vertx = Vertx.vertx();
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        Try<Disposable> registerRet = processor.register();

        assertTrue("Register must succeed", registerRet.isSuccess());

        Message<String> event = mock(Message.class);


        // Test private method
        Try<HandlerException> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "createErrorNoStackTrace",
                        HandlerErrorCode._400_BAD_REQUEST.toString(),
                        "TestException",
                        event));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        HandlerException result = whiteBoxResult.get();
        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", HandlerErrorCode._400_BAD_REQUEST.toString(),
                result.getErrorCode());

        assertEquals("Should have 0 error", 0, result.getErrors().size());
        assertEquals("Error Message Should Match", "TestException",
                result.getResponseMsg());

    }

    @Test
    public void testCreateErrorNoStackNullArgFailure() {
        Vertx vertx = Vertx.vertx();
        TLEventHandlerGood goodHandler = new TLEventHandlerGood();
        TLEventProcessor processor = new TLEventProcessor<>(vertx, goodHandler);

        assertNotNull("Processor must have been created.", processor);

        Try<Disposable> registerRet = processor.register();

        assertTrue("Register must succeed", registerRet.isSuccess());

        Message<String> event = mock(Message.class);


        // Test private method
        Try<HandlerException> whiteBoxResult =
                Try.of(() -> Whitebox.invokeMethod(processor, "createErrorNoStackTrace",
                        (String) null,
                        "TestException",
                        event));

        assertTrue("Private method invocation should succeed", whiteBoxResult.isSuccess());
        HandlerException result = whiteBoxResult.get();
        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", HandlerErrorCode._500_INTERNAL_SERVER_ERROR.toString(),
                result.getErrorCode());

        assertEquals("Should have 1 error", 1, result.getErrors().size());
    }

//    private HandlerException createError(String errorCode, Throwable exception, Message<String> event) {
//        HandlerReturn handlerReturn = new HandlerReturn(event, topic, Lists.newArrayList(exception),
//                exception.getMessage(), errorCode);
//        return new HandlerException(handlerReturn);
//    }
//
//    private HandlerException createErrorNoStackTrace(String errorCode, String message, Message<String> event) {
//        HandlerReturn handlerReturn = new HandlerReturn(event, topic, Lists.newArrayList(), message, errorCode);
//        return new HandlerException(handlerReturn);
//    }
}
