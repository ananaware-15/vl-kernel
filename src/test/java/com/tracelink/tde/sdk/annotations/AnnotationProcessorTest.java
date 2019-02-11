package com.tracelink.tde.sdk.annotations;

import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.sdk.annotations.testCases.testRec.TestEventHandler2;
import com.tracelink.tde.sdk.annotations.testCases.testRec.inner.TestEventHandler3;
import junit.framework.TestCase;
import org.junit.Test;

import java.io.IOException;
import java.util.List;

public class AnnotationProcessorTest extends TestCase {

    @Test
    public void testHello() throws InterruptedException, IOException, ClassNotFoundException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());

        final List<Class> classes = annotationProcessor.findAnnotatedClasses("com.tracelink.tde.sdk.annotations.testCases.test1", TLHandler.class);


        System.out.println("Classes: " + classes);

        assertEquals( 1, classes.size() );
        assertEquals( "TestEventHandler", classes.get(0).getSimpleName() );

    }

    @Test
    public void testHelloRecursive() throws InterruptedException, IOException, ClassNotFoundException {
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        final List<Class> classes = annotationProcessor.findAnnotatedClasses("com.tracelink.tde.sdk.annotations.testCases.testRec", TLHandler.class);

        System.out.println("Classes: " + classes);

        assertEquals( 2, classes.size() );

        assertTrue( "a", classes.contains(TestEventHandler2.class) );
        assertTrue( "b", classes.contains(TestEventHandler3.class) );


        TLHandler tlEventHandler = annotationProcessor.getAnnotation( TestEventHandler2.class, TLHandler.class );
        assertEquals( "app1:testSchemaTestEventHandler2:v1", tlEventHandler.input() );
        assertEquals( "app1:testSchema-responseTestEventHandler2:v1", tlEventHandler.output() );

    }

}
