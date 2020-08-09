package com.tracelink.dnp.sdk.annotations;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.sdk.annotations.testCases.testRec.TestEventHandler2;
import com.tracelink.dnp.sdk.annotations.testCases.testRec.inner.TestEventHandler3;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.TimeUnit;

public class AnnotationProcessorTest {

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", AnnotationProcessorTest.class.getSimpleName()));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", AnnotationProcessorTest.class.getSimpleName()));
        System.out.println("*************************************************************");
    }

    @Test
    public void testHello() throws InterruptedException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        Single<List<Class>> annotatedClasses = annotationProcessor
                .findAnnotatedClasses(Vertx.vertx(), null, "com.tracelink.dnp.sdk.annotations.testCases.test1",
                        TLHandler.class);

        annotatedClasses
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(classes -> "TestEventHandler".equals(classes.get(0).getSimpleName()))
                .assertValue(classes -> 1 == classes.size());
    }

    @Test
    public void testHelloRecursive() throws InterruptedException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        Single<List<Class>> annotatedClasses = annotationProcessor
                .findAnnotatedClasses(Vertx.vertx(),null, "com.tracelink.dnp.sdk.annotations.testCases.testRec",
                        TLHandler.class);

        annotatedClasses
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertValue(classes -> classes.contains(TestEventHandler2.class))
                .assertValue(classes -> classes.contains(TestEventHandler3.class))
                .assertValue(classes -> 2 == classes.size())
                .assertNoErrors();


        Try<TLHandler> tlEventHandler = annotationProcessor.getAnnotation(TestEventHandler2.class, TLHandler.class);
        Assert.assertTrue("Must have TLHandler annotation present", tlEventHandler.isSuccess());
        Assert.assertEquals("app1:testSchemaTestEventHandler2:v1", tlEventHandler.get().input());
        Assert.assertEquals("app1:testSchema-responseTestEventHandler2:v1", tlEventHandler.get().output());

    }

}
