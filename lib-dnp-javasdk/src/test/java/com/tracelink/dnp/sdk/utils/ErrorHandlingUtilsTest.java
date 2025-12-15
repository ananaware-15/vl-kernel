package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.BadGatewayException;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ConflictException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.GatewayTimeoutException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.events.impl.HandlerReturn;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.redisson.client.RedisTimeoutException;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertEquals;
import static org.powermock.api.mockito.PowerMockito.mock;

@SuppressWarnings("unchecked")
public class ErrorHandlingUtilsTest {

    private final ErrorHandlingUtils errorHandlingUtils = new ErrorHandlingUtils();

    @Mock
    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = PowerMockito.mock(ContextLogger.class);
    }

    @Test
    public void testCreateErrorMessageDnpException() {
        Message<String> event = PowerMockito.mock(Message.class);

        HandlerReturn handlerReturn = new HandlerReturn(event, "testHandler",
                Lists.newArrayList(new BadRequestException("TestErr1")),
                "Handler Failed", new BadRequestException("TestErr1"));

        HandlerException handlerException = new HandlerException(handlerReturn);

        String respTopic = "bar";
        Pair<DeliveryOptions, String> result =
                errorHandlingUtils.createErrorMessage(handlerException, "foo", respTopic, logger);

        var optHeaders = Optional.ofNullable(result.getLeft().getHeaders().get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(tryResponseHdrs.isSuccess(), is(true));

        var headers = tryResponseHdrs.get();
        assertThat(headers.getEventName(), is(respTopic));
        assertThat(headers.getIsErr(), is(true));
        assertThat(headers.getExceptionName(), is(BadRequestException.class.getSimpleName()));
        assertThat(headers.getErrMsg(), is("Handler Failed"));
    }

    @Test
    public void testCreateErrorMessageNewDnpException() {
        Message<String> event = PowerMockito.mock(Message.class);
        Map<String, String> errArgs = new HashMap<>();
        errArgs.put("var1", "Invalid Id");
        errArgs.put("var2", "1234");
        errArgs.put("var3", "code: 400");

        BadRequestException requestException = new BadRequestException("app.resource.err", errArgs);

        HandlerReturn handlerReturn = new HandlerReturn(event, "testHandler",
                Lists.newArrayList(requestException), requestException.getMessage(), requestException);

        HandlerException handlerException = new HandlerException(handlerReturn);

        String respTopic = "bar";
        Pair<DeliveryOptions, String> result =
                errorHandlingUtils.createErrorMessage(handlerException, "foo", respTopic, logger);

        var optHeaders = Optional.ofNullable(result.getLeft().getHeaders().get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(tryResponseHdrs.isSuccess(), is(true));

        var headers = tryResponseHdrs.get();
        assertThat(headers.getEventName(), is(respTopic));
        assertThat(headers.getIsErr(), is(true));
        assertThat(headers.getExceptionName(), is(BadRequestException.class.getSimpleName()));
        assertThat(headers.getErrArgs().get("var1"), is("Invalid Id"));
        assertThat(headers.getErrArgs().get("var2"), is("1234"));
        assertThat(headers.getErrArgs().get("var3"), is("code: 400"));
        // TODO uncomment this once gateway is ready to consume the new error handling
        //assertThat(headers.getErrCode(), is(BadRequestException.class.getSimpleName()));
        assertThat(headers.getErrMsg(), is(requestException.getResourceKey()));
    }

    @Test
    public void testCreateErrorMessageDnpExceptionWithoutHandlerException() {
        String respTopic = "bar";
        Pair<DeliveryOptions, String> result =
                errorHandlingUtils.createErrorMessage(new BadRequestException("TestErr1"), "foo", respTopic, logger);

        var optHeaders = Optional.ofNullable(result.getLeft().getHeaders().get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(tryResponseHdrs.isSuccess(), is(true));

        var headers = tryResponseHdrs.get();
        assertThat(headers.getEventName(), is(respTopic));
        assertThat(headers.getIsErr(), is(true));
        assertThat(headers.getExceptionName(), is(BadRequestException.class.getSimpleName()));
        assertThat(headers.getErrMsg(), is("TestErr1"));
    }

    @Test
    public void testCreateErrorMessageNonDnpExceptionWithoutHandlerException() {
        String respTopic = "bar";
        Pair<DeliveryOptions, String> result =
                errorHandlingUtils.createErrorMessage(new RedisTimeoutException("TestErr1"), "foo", respTopic, logger);

        var optHeaders = Optional.ofNullable(result.getLeft().getHeaders().get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(tryResponseHdrs.isSuccess(), is(true));

        var headers = tryResponseHdrs.get();
        assertThat(headers.getEventName(), is(respTopic));
        assertThat(headers.getIsErr(), is(true));
        assertThat(headers.getExceptionName(), is(ServiceTemporaryUnavailableException.class.getSimpleName()));
        assertThat(headers.getErrMsg(), is("TestErr1"));
    }

    @Test
    public void testCreateErrorMessageNonDnpException() {
        String respTopic = "bar";
        Pair<DeliveryOptions, String> result =
                errorHandlingUtils.createErrorMessage(new IllegalArgumentException("TestErr1"), "foo", respTopic,
                        logger);

        var optHeaders = Optional.ofNullable(result.getLeft().getHeaders().get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(tryResponseHdrs.isSuccess(), is(true));

        var headers = tryResponseHdrs.get();
        assertThat(headers.getEventName(), is(respTopic));
        assertThat(headers.getExceptionName(), is(InternalServerErrorException.class.getSimpleName()));
        assertThat(headers.getErrMsg(), is("TestErr1"));
    }

    @Test
    public void testCreateErrorMessageNullException() {
        String respTopic = "bar";
        Pair<DeliveryOptions, String> result =
                errorHandlingUtils.createErrorMessage(null, "foo", respTopic, logger);

        var optHeaders = Optional.ofNullable(result.getLeft().getHeaders().get("headerJson"));
        assertThat(optHeaders.isPresent(), is(true));

        var tryResponseHdrs = Try.of(() -> Json.decodeValue(optHeaders.get(), HeadersInternalResponseHeaderV2.class));
        assertThat(tryResponseHdrs.isSuccess(), is(true));

        var headers = tryResponseHdrs.get();
        assertThat(headers.getEventName(), is(respTopic));
        assertThat(headers.getExceptionName(), is(InternalServerErrorException.class.getSimpleName()));
        assertThat(headers.getErrMsg(), is("Internal Server Error"));
    }

    @Test
    public void testCreateErrorSuccess() {
        Message<String> event = mock(Message.class);
        HandlerException result =
                errorHandlingUtils.createDnpError(new BadRequestException("TestException"),
                        event,
                        "foo:bar:v1");

        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", BadRequestException.class.getSimpleName(),
                result.getErrors().get(0).getClass().getSimpleName());

        assertEquals("Should have 1 error", 1, result.getErrors().size());
        assertEquals("Error Message Should Match", "TestException",
                result.getErrors().get(0).getMessage());

    }

    @Test
    public void testCreateErrorNullArgFailure() {
        Message<String> event = mock(Message.class);
        HandlerException result =
                errorHandlingUtils.createDnpError(new InternalServerErrorException("TestException"),
                        event,
                        "foo:bar:v1");

        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", InternalServerErrorException.class.getSimpleName(),
                result.getErrors().get(0).getClass().getSimpleName());

        assertEquals("Should have 1 error", 1, result.getErrors().size());
    }

    @Test
    public void testCreateErrorNoStackSuccess() {
        Message<String> event = mock(Message.class);
        HandlerException result =
                errorHandlingUtils.createDnpError(new BadRequestException("TestException"),
                        event,
                        "foo:bar:v1");
        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", BadRequestException.class.getSimpleName(),
                result.getErrors().get(0).getClass().getSimpleName());

        assertEquals("Should have 1 error", 1, result.getErrors().size());
        assertEquals("Error Message Should Match", "TestException",
                result.getResponseMsg());
    }

    @Test
    public void testCreateErrorNoStackNullArgFailure() {
        Message<String> event = mock(Message.class);
        HandlerException result =
                errorHandlingUtils.createDnpError(new InternalServerErrorException("Test exception"),
                        event,
                        "foo:bar:v1");
        assertEquals("Returned data type should match",
                HandlerException.class.getSimpleName(),
                result.getClass().getSimpleName());

        assertEquals("Error Code Should Match", InternalServerErrorException.class.getSimpleName(),
                result.getErrors().get(0).getClass().getSimpleName());

        assertEquals("Should have 1 error", 1, result.getErrors().size());
    }

    @Test
    public void testConvertHeaderWithNameToException() {
        HeadersInternalResponseHeaderV2 header = buildHeader("400", "BadRequestException");
        DnpException exception = errorHandlingUtils.convertHeaderToException(header, logger, null);
        assertThat(exception, is(not(nullValue())));
        assertThat(exception, is(instanceOf(BadRequestException.class)));
        assertThat(exception.getMessage(), is("DEMO"));
    }

    @Test
    public void testConvertHeaderWithCodeToException() {
        HeadersInternalResponseHeaderV2 header = buildHeader("400_BAD_REQUEST", null);
        DnpException exception = errorHandlingUtils.convertHeaderToException(header, logger, null);
        assertThat(exception, is(not(nullValue())));
        assertThat(exception, is(instanceOf(BadRequestException.class)));
        assertThat(exception.getMessage(), is("DEMO"));
    }

    @Test
    public void testConvertHeaderWithNameToExceptionFailure() {
        HeadersInternalResponseHeaderV2 header = buildHeader("400", "NoSuchExceptionName");
        DnpException exception = errorHandlingUtils.convertHeaderToException(header, logger, null);
        assertThat(exception, is(not(nullValue())));
        assertThat(exception, is(instanceOf(InternalServerErrorException.class)));
        assertThat(exception.getMessage(), is("DEMO"));
    }

    @Test
    public void testConvertHeaderWithNoHeader() {
        Throwable ex = new NullPointerException();
        DnpException exception = errorHandlingUtils.convertHeaderToException(null, logger, ex);
        assertThat(exception, is(not(nullValue())));
        assertThat(exception, is(instanceOf(InternalServerErrorException.class)));
        assertThat(exception.getCause(), is(ex));
    }

    @Test
    public void testGetErrorCodes() {

        class MyOwnException extends Exception {
            MyOwnException(String message) {
                super(message);
            }
        }

        // list of exception and its expected errorCode
        List<Pair<Exception, String>> inputs = List.of(
                Pair.of(new BadRequestException(""), "400"),
                Pair.of(new AccessDeniedException(""), "401"),
                Pair.of(new ForbiddenException(""), "403"),
                Pair.of(new NotFoundException(""), "404"),
                Pair.of(new ConflictException(""), "409"),
                Pair.of(new InternalServerErrorException(""), "500"),
                Pair.of(new BadGatewayException(""), "502"),
                Pair.of(new ServiceTemporaryUnavailableException(""), "503"),
                Pair.of(new GatewayTimeoutException(""), "504"),
                Pair.of(new Exception(""), "400"),
                Pair.of(new MyOwnException(""), "400")
        );

        inputs.forEach(input -> {
            Exception ex = input.getLeft();
            String expectedErrorCode = input.getRight();
            Assert.assertEquals(ErrorHandlingUtils.getErrorCode(ex), expectedErrorCode);
        });
    }

    private HeadersInternalResponseHeaderV2 buildHeader(String errorCode, String exceptionName) {
        HeaderContextV2 headerContext = new HeaderContextV2()
                .withAppName("foo")
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withTimestamp(utcNow());

        HeadersInternalResponseHeaderV2 header = new HeadersInternalResponseHeaderV2()
                .withContext(headerContext)
                .withEventName("foo:foo-bar:v1")
                .withErrMsg("DEMO")
                .withIsErr(true)
                .withLicensePlate("XXYY");

        if (StringUtils.isNotEmpty(errorCode)) {
            header.setErrCode(errorCode);
        }
        if (StringUtils.isNotEmpty(exceptionName)) {
            header.setExceptionName(exceptionName);
        }

        return header;
    }
}