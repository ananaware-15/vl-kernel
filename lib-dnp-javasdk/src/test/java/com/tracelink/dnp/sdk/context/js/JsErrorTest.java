package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class JsErrorTest {

    @Test
    public void testConstruct() {
        try {
            doWork();
            fail("doWork should throw an exception");
        } catch (DnpException ex) {
            JsError error = new JsError(ex);
            assertJsError(error);
            assertThrowable(error.toThrowable(), ex);
        }
    }

    @Test
    public void testFromMap() {
        try {
            doWork();
            fail("doWork should throw an exception");
        } catch (DnpException ex) {
            JsError error = new JsError(ex);

            Map<String, Object> map = Map.of(
                    "name", error.getName(),
                    "message", error.getMessage(),
                    "stack", error.getStack()
            );

            JsError jsError = JsError.fromMap(map);
            assertJsError(jsError);
            assertThrowable(jsError.toThrowable(), ex);
        }
    }

    @Test
    public void testNPE() {
        try {
            doWorkNPE();
            fail("doWorkNPE should throw an exception");
        } catch (Exception ex) {
            JsError error = new JsError(ex);
            assertJsErrorNPE(error);
            assertThrowableNPE(error.toThrowable(), ex);
        }
    }

    private void assertJsError(JsError error) {
        assertThat(error.getName(), is("NotFoundException"));
        assertThat(error.getMessage(), is("Thing not found"));

        String[] stackParts = error.getStack().split("\n");
        assertThat(stackParts.length, greaterThan(3));
        assertThat(stackParts[0], is(error.getName() + ": " + error.getMessage()));
        assertThat(stackParts[1], startsWith("    at "));
        assertThat(stackParts[1], containsString(" doWorkFinal "));
        assertThat(stackParts[2], startsWith("    at "));
        assertThat(stackParts[2], containsString(" doMoreWork "));
        assertThat(stackParts[3], startsWith("    at "));
        assertThat(stackParts[3], containsString(" doWork "));
    }

    private void assertThrowable(Throwable th, DnpException ex) {
        assertThat(th, is(notNullValue()));
        assertThat(th, is(instanceOf(NotFoundException.class)));
        assertThat(th.getMessage(), is(ex.getMessage()));

        StackTraceElement[] stack = th.getStackTrace();
        assertThat(stack.length, greaterThan(3));
        assertThat(stack[0].getClassName(), is(this.getClass().getName()));
        assertThat(stack[0].getMethodName(), is("doWorkFinal"));
        assertThat(stack[1].getClassName(), is(this.getClass().getName()));
        assertThat(stack[1].getMethodName(), is("doMoreWork"));
        assertThat(stack[2].getClassName(), is(this.getClass().getName()));
        assertThat(stack[2].getMethodName(), is("doWork"));
    }

    private void assertJsErrorNPE(JsError error) {
        assertThat(error.getName(), is(NullPointerException.class.getName()));
        assertThat(error.getMessage(), is(NullPointerException.class.getName()));

        String[] stackParts = error.getStack().split("\n");
        assertThat(stackParts.length, greaterThan(3));
        assertThat(stackParts[0], is(error.getName() + ": " + error.getMessage()));
        assertThat(stackParts[1], startsWith("    at "));
        assertThat(stackParts[1], containsString(" doWorkFinalNPE "));
        assertThat(stackParts[2], startsWith("    at "));
        assertThat(stackParts[2], containsString(" doMoreWorkNPE "));
        assertThat(stackParts[3], startsWith("    at "));
        assertThat(stackParts[3], containsString(" doWorkNPE "));
    }

    private void assertThrowableNPE(Throwable th, Exception ex) {
        assertThat(th, is(notNullValue()));
        assertThat(th, is(instanceOf(ex.getClass())));
        assertThat(th.getMessage(), is(ex.getClass().getName()));

        StackTraceElement[] stack = th.getStackTrace();
        assertThat(stack.length, greaterThan(3));
        assertThat(stack[0].getClassName(), is(this.getClass().getName()));
        assertThat(stack[0].getMethodName(), is("doWorkFinalNPE"));
        assertThat(stack[1].getClassName(), is(this.getClass().getName()));
        assertThat(stack[1].getMethodName(), is("doMoreWorkNPE"));
        assertThat(stack[2].getClassName(), is(this.getClass().getName()));
        assertThat(stack[2].getMethodName(), is("doWorkNPE"));
    }

    private void doWork() throws DnpException {
        doMoreWork();
    }

    private void doMoreWork() throws DnpException {
        doWorkFinal();
    }

    @SuppressWarnings("deprecation")
    private void doWorkFinal() throws DnpException {
        throw new NotFoundException("Thing not found");
    }

    private void doWorkNPE() {
        doMoreWorkNPE();
    }

    private void doMoreWorkNPE() {
        doWorkFinalNPE();
    }

    private void doWorkFinalNPE() {
        throw new NullPointerException();
    }
}
