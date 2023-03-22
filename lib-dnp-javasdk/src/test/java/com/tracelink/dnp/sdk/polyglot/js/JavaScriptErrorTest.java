package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import org.junit.Test;

import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class JavaScriptErrorTest {

    private static final String EX_MESSAGE = "Expected";

    @Test
    public void testFromException() {
        try {
            doWork();
        } catch (Exception ex) {
            JavaScriptError jsError = JavaScriptError.fromException(ex);
            assertThat(jsError.getName(), is(BadRequestException.class.getSimpleName()));
            assertThat(jsError.getMessage(), is(EX_MESSAGE));
            assertThat(jsError.getStack(), containsString("doWork"));
            assertThat(jsError.getStack(), containsString("doMoreWork"));
            assertThat(jsError.getStack(), containsString("doEvenMoreWork"));
        }
    }

    @Test
    public void testFromMap() {
        Map<String, Object> map = Map.of(
                "name", BadRequestException.class.getSimpleName(),
                "message", EX_MESSAGE,
                "stack", "doWork"
        );

        JavaScriptError jsError = JavaScriptError.fromMap(map);
        assertThat(jsError.getName(), is(BadRequestException.class.getSimpleName()));
        assertThat(jsError.getMessage(), is(EX_MESSAGE));
        assertThat(jsError.getStack(), containsString("doWork"));

        String json = jsError.toString();
        assertThat(json, containsString("\"name\":\"BadRequestException\""));
        assertThat(json, containsString("\"message\":\"Expected\""));
        assertThat(json, containsString("\"stack\":\"doWork\""));
    }

    @Test
    public void testToThrowable() {
        try {
            doWork();
        } catch (Exception ex) {
            JavaScriptError jsError = JavaScriptError.fromException(ex);
            Throwable throwable = jsError.toThrowable();
            assertThat(throwable, is(instanceOf(BadRequestException.class)));
            assertThat(throwable.getMessage(), is(ex.getMessage()));

            StackTraceElement[] stackTrace = throwable.getStackTrace();
            StackTraceElement[] expected = ex.getStackTrace();
            verifyStackElement(stackTrace[0], expected[0]);
            verifyStackElement(stackTrace[1], expected[1]);
            verifyStackElement(stackTrace[2], expected[2]);
            verifyStackElement(stackTrace[3], expected[3]);
        }
    }

    private void verifyStackElement(StackTraceElement test, StackTraceElement expected) {
        assertThat(test.getClassName(), is(expected.getClassName()));
        assertThat(test.getMethodName(), is(expected.getMethodName()));
        assertThat(test.getLineNumber(), is(expected.getLineNumber()));
    }

    private void doWork() throws DnpException {
        doMoreWork();
    }

    private void doMoreWork() throws DnpException {
        doEvenMoreWork();
    }

    private void doEvenMoreWork() throws DnpException {
        throw new BadRequestException(EX_MESSAGE);
    }
}
