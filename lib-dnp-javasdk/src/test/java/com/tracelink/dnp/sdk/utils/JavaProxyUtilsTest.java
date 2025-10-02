package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.testutils.UnitTestUtils;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.mockito.ArgumentMatchers.any;

public class JavaProxyUtilsTest {

    private ContextLogger logger;

    @Before
    public void beforeEach() {
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
    }

    @Test
    public void testGetProxyTargetSuccess() {
        String testName = "testGetProxyTargetSuccess";
        MyClass myClass = new MyClass(testName);
        MyInterface myInterface = setupProxy(myClass);
        assertThat(myInterface.getName(), is(testName));

        MyInterface target = JavaProxyUtils.getProxyTarget(MyProxy.class,
                "target",
                myInterface,
                MyInterface.class,
                logger::warn);

        assertThat(target, is(notNullValue()));
        assertThat(target, is(not(myInterface)));
        assertThat(target, is(myClass));
        assertThat(target.getName(), is(testName));

        Mockito.verify(logger, Mockito.never()).warn(any(String.class), any(Throwable.class));
    }

    @Test
    public void testGetProxyTargetNotAProxy() {
        String testName = "testGetProxyTargetNotAProxy";
        MyInterface myInterface = new MyClass(testName);

        MyInterface target = JavaProxyUtils.getProxyTarget(MyProxy.class,
                "target",
                myInterface,
                MyInterface.class,
                logger::warn);

        assertThat(target, is(notNullValue()));
        assertThat(target, is(myInterface));

        Mockito.verify(logger).warn(any(String.class), any(Throwable.class));
    }

    private MyInterface setupProxy(MyClass myClass) {
        return (MyInterface) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class[]{MyInterface.class},
                new MyProxy(myClass));
    }

    private interface MyInterface {
        String getName();
    }

    private static class MyClass implements MyInterface {
        private final String name;

        MyClass(String name) {
            this.name = name;
        }

        @Override
        public String getName() {
            return name;
        }
    }

    private static class MyProxy implements InvocationHandler {
        private final Object target;

        MyProxy(Object target) {
            this.target = target;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            return method.invoke(target, args);
        }
    }
}
