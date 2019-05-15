package com.tracelink.tde.sdk.annotations;

import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.sdk.annotations.testCases.testRec.TestEventHandler2;
import com.tracelink.tde.sdk.annotations.testCases.testRec.inner.TestEventHandler3;
import com.tracelink.dnp.utils.functional.Try;
import junit.framework.TestCase;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import java.io.IOException;
import java.util.List;

public class AnnotationProcessorTest extends TestCase {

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
    public void testHello() throws InterruptedException, IOException, ClassNotFoundException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());

        final Try<List<Class>> tryClasses = annotationProcessor
                .findAnnotatedClasses(null,"com.tracelink.tde.sdk.annotations.testCases.test1",
                        TLHandler.class);


        assertTrue("Expected processor to succeed", tryClasses.isSuccess());

        List<Class> classes = tryClasses.get();
        System.out.println("Classes: " + classes);

        assertEquals( 1, classes.size() );
        assertEquals( "TestEventHandler", classes.get(0).getSimpleName() );

    }

    @Test
    public void testHelloRecursive() throws InterruptedException, IOException, ClassNotFoundException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        final Try<List<Class>> tryClasses = annotationProcessor
                .findAnnotatedClasses(null,"com.tracelink.tde.sdk.annotations.testCases.testRec",
                        TLHandler.class);

        assertTrue("Expected processor to succeed", tryClasses.isSuccess());

        List<Class> classes = tryClasses.get();
        System.out.println("Classes: " + classes);

        assertEquals( 2, classes.size() );

        assertTrue( "a", classes.contains(TestEventHandler2.class) );
        assertTrue( "b", classes.contains(TestEventHandler3.class) );


        Try<TLHandler> tlEventHandler = annotationProcessor.getAnnotation(TestEventHandler2.class, TLHandler.class);
        assertTrue("Must have TLHandler annotation present", tlEventHandler.isSuccess());
        assertEquals( "app1:testSchemaTestEventHandler2:v1", tlEventHandler.get().input() );
        assertEquals( "app1:testSchema-responseTestEventHandler2:v1", tlEventHandler.get().output() );

    }

}
