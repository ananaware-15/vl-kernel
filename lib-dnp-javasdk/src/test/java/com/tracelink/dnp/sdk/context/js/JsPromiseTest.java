package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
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
    private static final String errorText = "Expected ${error} $5";
    private static final String expectedErrorText = "Expected {error} $5";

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
                    assertThat(map.get("message"), is(expectedErrorText));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + expectedErrorText + "\n    at testGenericError "));
                })
                .test()
                .awaitCount(1)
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
                    assertThat(map.get("message"), is(expectedErrorText));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + expectedErrorText + "\n    at testBadRequestError "));
                })
                .test()
                .awaitCount(1)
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
                    assertThat(map.get("message"), is(expectedErrorText));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + expectedErrorText + "\n    at testNotFoundError "));
                })
                .test()
                .awaitCount(1)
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
        PowerMockito.when(JsUtils.toUncachedSource(anyString(), anyString(), anyString())).thenCallRealMethod();

        runNoLibCommonsErrorsTest(" run 0");
        runNoLibCommonsErrorsTest(" run 1");
    }

    private void runNoLibCommonsErrorsTest(String additionalText) {
        String errMessage = errorText + additionalText;
        String expectedErrMessage = expectedErrorText + additionalText;
        Throwable th = new BadRequestException(errMessage);
        setupContext(th);

        jsEntity.asyncExecute()
                .doOnSuccess(resp -> {
                    Map<String, Object> map = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).get();
                    assertThat(map.get("isError"), is(true));
                    assertThat(map.get("isBadRequest"), is(false));
                    assertThat(map.get("isNotFound"), is(false));
                    assertThat(map.get("name"), is(th.getClass().getName()));
                    assertThat(map.get("message"), is(expectedErrMessage));
                    assertThat(map.get("stack").toString(),
                            startsWith(th.getClass().getSimpleName() + ": " + expectedErrMessage + "\n    at runNoLibCommonsErrorsTest "));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testBigErrorText() {
        Throwable th = new BadRequestException(bigErrorText);
        setupContext(th);
        String expectedText = bigErrorText.replaceAll("\\$(\\{[a-zA-Z0-9]*})", "$1");
        String expectedStack = th.getClass().getSimpleName() + ": "
                +  expectedText.substring(0, 100).replaceAll("\n", " ")
                + "...\n    at testBigErrorText ";

        jsEntity.asyncExecute()
                .doOnSuccess(resp -> {
                    Map<String, Object> map = Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).get();
                    assertThat(map.get("isError"), is(true));
                    assertThat(map.get("isBadRequest"), is(true));
                    assertThat(map.get("isNotFound"), is(false));
                    assertThat(map.get("name"), is(th.getClass().getSimpleName()));
                    assertThat(map.get("message"), is(expectedText));
                    assertThat(map.get("stack").toString(), startsWith(expectedStack));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private void setupContext(Throwable ex) {
        EventClientRx event = PowerMockito.mock(EventClientRx.class);
        PowerMockito.when(event.send(anyString(), anyString())).thenReturn(Single.error(ex));
        MPFTestBaseHelper.initGetModelObjectTreeMock("src/test/resources/data/mpf/messageclient/getModeledObjectTree.json",
                event);

        TransportClientRx transport = PowerMockito.mock(TransportClientRx.class);
        PowerMockito.when(transport.events()).thenReturn(event);

        DnpContextRx contextSpy = PowerMockito.spy(dnpContext);
        PowerMockito.when(contextSpy.transport()).thenReturn(transport);

        PowerMockito.when(eventBus.rxRequest(anyString(), any(), any(DeliveryOptions.class)))
                .thenReturn(Single.error(ex));
    }

    private static final String bigErrorText = "5 exceptions occurred. \nfreemarker.core.InvalidReferenceException: " +
            "The following has evaluated to null or missing:\n==> aptBusinessObjectId  [in template " +
            "\"agile-process-teams/PROCESS_ADDED-subject.ftl\" at line 1, column 15]\n\n----\nTip: If the " +
            "failing expression is known to legally refer to something that's sometimes null or missing, either " +
            "specify a default value like myOptionalVar!myDefault, or use <#if " +
            "myOptionalVar??>when-present<#else>when-missing</#if>. (These only cover the last step of the " +
            "expression; to cover the whole expression, use parenthesis: (myOptionalVar.foo)!myDefault, " +
            "(myOptionalVar.foo)??\n----\n\n----\nFTL stack trace (\"~\" means nesting-related):\n\t- " +
            "Failed at: ${aptBusinessObjectId}  [in template \"agile-process-teams/PROCESS_ADDED-subject.ftl\" at" +
            " line 1, column 13]\n\t- Reached through: #include \"PROCESS_ADDED-subject.ftl\"  [in template " +
            "\"agile-process-teams/PROCESS_ADDED-email-subject.ftl\" at line 1, column 1]\n----\nfreemarker" +
            ".core.InvalidReferenceException: The following has evaluated to null or missing:\n==> " +
            "aptBusinessObjectId  [in template \"agile-process-teams/PROCESS_ADDED-body.ftl\" at line 1, column " +
            "21]\n\n----\nTip: If the failing expression is known to legally refer to something that's sometimes " +
            "null or missing, either specify a default value like myOptionalVar!myDefault, or use <#if " +
            "myOptionalVar??>when-present<#else>when-missing</#if>. (These only cover the last step of the " +
            "expression; to cover the whole expression, use parenthesis: (myOptionalVar.foo)!myDefault, " +
            "(myOptionalVar.foo)??\n----\n\n----\nFTL stack trace (\"~\" means nesting-related):\n\t- " +
            "Failed at: ${aptBusinessObjectId}  [in template \"agile-process-teams/PROCESS_ADDED-body.ftl\" at " +
            "line 1, column 19]\n----\nfreemarker.core.InvalidReferenceException: The following has evaluated to " +
            "null or missing:\n==> aptBusinessObjectId  [in template \"agile-process-teams/PROCESS_ADDED-body" +
            ".ftl\" at line 1, column 21]\n\n----\nTip: If the failing expression is known to legally refer to " +
            "something that's sometimes null or missing, either specify a default value like myOptionalVar!myDefault," +
            " or use <#if myOptionalVar??>when-present<#else>when-missing</#if>. (These only cover the last step of " +
            "the expression; to cover the whole expression, use parenthesis: (myOptionalVar.foo)!myDefault, " +
            "(myOptionalVar.foo)??\n----\n\n----\nFTL stack trace (\"~\" means nesting-related):\n\t- " +
            "Failed at: ${aptBusinessObjectId}  [in template \"agile-process-teams/PROCESS_ADDED-body.ftl\" at " +
            "line 1, column 19]\n\t- Reached through: #include \"PROCESS_ADDED-body.ftl\"  [in template " +
            "\"agile-process-teams/PROCESS_ADDED-email-html.ftl\" at line 5, column 1]\n----\nfreemarker.core" +
            ".InvalidReferenceException: The following has evaluated to null or missing:\n==> aptBusinessObjectId  " +
            "[in template \"agile-process-teams/PROCESS_ADDED-subject.ftl\" at line 1, column " +
            "15]\n\n----\nTip: If the failing expression is known to legally refer to something that's sometimes " +
            "null or missing, either specify a default value like myOptionalVar!myDefault, or use <#if " +
            "myOptionalVar??>when-present<#else>when-missing</#if>. (These only cover the last step of the " +
            "expression; to cover the whole expression, use parenthesis: (myOptionalVar.foo)!myDefault, " +
            "(myOptionalVar.foo)??\n----\n\n----\nFTL stack trace (\"~\" means nesting-related):\n\t- " +
            "Failed at: ${aptBusinessObjectId}  [in template \"agile-process-teams/PROCESS_ADDED-subject.ftl\" at" +
            " line 1, column 13]\n----\nfreemarker.core.InvalidReferenceException: The following has evaluated to " +
            "null or missing:\n==> aptBusinessObjectId  [in template \"agile-process-teams/PROCESS_ADDED-body" +
            ".ftl\" at line 1, column 21]\n\n----\nTip: If the failing expression is known to legally refer to " +
            "something that's sometimes null or missing, either specify a default value like myOptionalVar!myDefault," +
            " or use <#if myOptionalVar??>when-present<#else>when-missing</#if>. (These only cover the last step of " +
            "the expression; to cover the whole expression, use parenthesis: (myOptionalVar.foo)!myDefault, " +
            "(myOptionalVar.foo)??\n----\n\n----\nFTL stack trace (\"~\" means nesting-related):\n\t- " +
            "Failed at: ${aptBusinessObjectId}  [in template \"agile-process-teams/PROCESS_ADDED-body.ftl\" at " +
            "line 1, column 19]\n\t- Reached through: #include \"PROCESS_ADDED-body.ftl\"  [in template " +
            "\"agile-process-teams/PROCESS_ADDED-email-text.ftl\" at line 1, column 1]\n----";
}
