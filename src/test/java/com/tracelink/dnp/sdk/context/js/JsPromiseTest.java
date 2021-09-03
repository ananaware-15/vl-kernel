package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import io.vertx.core.eventbus.DeliveryOptions;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({JsUtils.class})
public class JsPromiseTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/js/jsPromiseTest.js";
    private static final String errorText = "Expected";

    private JsTestEntity jsEntity;

    public JsPromiseTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        jsEntity = createEntity();
    }

    @Test
    public void testGenericError() {
        Throwable th = new InternalServerErrorException(errorText);
        setupContext(th);

        jsEntity.asyncExecute()
                .doOnSuccess(resp -> {
                    Map<String, Object> map = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).get();
                    assertThat(map.get("isError"), is(true));
                    assertThat(map.get("isBadRequest"), is(false));
                    assertThat(map.get("isNotFound"), is(false));
                    assertThat(map.get("name"), is("Error"));
                    assertThat(map.get("message"), is(errorText));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + errorText + "\n    at testGenericError "));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testBadRequestError() {
        Throwable th = new BadRequestException(errorText);
        setupContext(th);

        jsEntity.asyncExecute()
                .doOnSuccess(resp -> {
                    Map<String, Object> map = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).get();
                    assertThat(map.get("isError"), is(true));
                    assertThat(map.get("isBadRequest"), is(true));
                    assertThat(map.get("isNotFound"), is(false));
                    assertThat(map.get("name"), is(th.getClass().getSimpleName()));
                    assertThat(map.get("message"), is(errorText));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + errorText + "\n    at testBadRequestError "));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testNotFoundError() {
        Throwable th = new NotFoundException(errorText);
        setupContext(th);

        jsEntity.asyncExecute()
                .doOnSuccess(resp -> {
                    Map<String, Object> map = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).get();
                    assertThat(map.get("isError"), is(true));
                    assertThat(map.get("isBadRequest"), is(false));
                    assertThat(map.get("isNotFound"), is(true));
                    assertThat(map.get("name"), is(th.getClass().getSimpleName()));
                    assertThat(map.get("message"), is(errorText));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + errorText + "\n    at testNotFoundError "));
                })
                .test()
                .assertNoErrors();
    }

    @Test
    public void testNoLibCommonsErrors() {
        // When toUncachedSource() returns null the code will go into the "Failed to create detailed JS Error" path
        // letting us test backwards compatibility
        PowerMockito.mockStatic(JsUtils.class);
        PowerMockito.when(JsUtils.javaExceptionToError(any(), any(), any())).thenCallRealMethod();
        PowerMockito.when(JsUtils.toUncachedSource(anyString(), anyString()))
                .thenReturn(null).thenCallRealMethod()
                .thenReturn(null).thenCallRealMethod();

        runNoLibCommonsErrorsTest(" run 0");
        runNoLibCommonsErrorsTest(" run 1");
    }

    private void runNoLibCommonsErrorsTest(String additionalText) {
        String errMessage = errorText + additionalText;
        Throwable th = new BadRequestException(errMessage);
        setupContext(th);

        jsEntity.asyncExecute()
                .doOnSuccess(resp -> {
                    Map<String, Object> map = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).get();
                    assertThat(map.get("isError"), is(true));
                    assertThat(map.get("isBadRequest"), is(false));
                    assertThat(map.get("isNotFound"), is(false));
                    assertThat(map.get("name"), is(th.getClass().getName()));
                    assertThat(map.get("message"), is(errMessage));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + errMessage + "\n    at runNoLibCommonsErrorsTest "));
                })
                .test()
                .assertNoErrors();
    }

    private void setupContext(Throwable ex) {
        EventClientRx event = PowerMockito.mock(EventClientRx.class);
        PowerMockito.when(event.send(anyString(), anyString())).thenReturn(Single.error(ex));

        TransportClientRx transport = PowerMockito.mock(TransportClientRx.class);
        PowerMockito.when(transport.events()).thenReturn(event);

        DnpContextRx contextSpy = PowerMockito.spy(dnpContext);
        PowerMockito.when(contextSpy.transport()).thenReturn(transport);

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.error(ex));
    }
}
