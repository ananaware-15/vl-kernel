package com.tracelink.tde.sdk.annotations;

import com.tracelink.tde.api.annotation.TLEventHandler;
import com.tracelink.tde.sdk.annotations.testCases.testRec.TestEventHandler2;
import com.tracelink.tde.sdk.annotations.testCases.testRec.inner.TestEventHandler3;
import junit.framework.TestCase;
import org.junit.Test;

import java.io.IOException;
import java.util.List;

public class AnnotationProcessorTest extends TestCase {

    @Test
    public void testHello() throws InterruptedException, IOException, ClassNotFoundException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor();

        final List<Class> classes = annotationProcessor.findAnnotatedClasses("com.tracelink.tde.sdk.annotations.testCases.test1", TLEventHandler.class);


        System.out.println("Classes: " + classes);

        assertEquals( 1, classes.size() );
        assertEquals( "TestEventHandler", classes.get(0).getSimpleName() );

    }

    @Test
    public void testHelloRecursive() throws InterruptedException, IOException, ClassNotFoundException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor();
        final List<Class> classes = annotationProcessor.findAnnotatedClasses("com.tracelink.tde.sdk.annotations.testCases.testRec", TLEventHandler.class);

        System.out.println("Classes: " + classes);

        assertEquals( 2, classes.size() );

        assertTrue( "a", classes.contains(TestEventHandler2.class) );
        assertTrue( "b", classes.contains(TestEventHandler3.class) );


        TLEventHandler tlEventHandler = annotationProcessor.getAnnotation( TestEventHandler2.class, TLEventHandler.class );
        assertEquals( "app1:testSchemaTestEventHandler2:v1", tlEventHandler.input() );
        assertEquals( "app1:testSchema-responseTestEventHandler2:v1", tlEventHandler.output() );

    }

}
