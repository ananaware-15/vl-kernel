package com.tracelink.dnp.sdk.annotations;

import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.testCases.testLocalization.TestLocalizationTestHandler;
import com.tracelink.dnp.sdk.annotations.testCases.testRec.TestEventHandler2;
import com.tracelink.dnp.sdk.annotations.testCases.testRec.inner.TestEventHandler3;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.utils.TestUtils.setupThreading;
import static org.powermock.api.mockito.PowerMockito.mock;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({Schedulers.class})
@Deprecated
public class AnnotationProcessorTest {

    ModuleContext moduleContext;
    ContextLogger logger =  mock(ContextLogger.class);

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + AnnotationProcessorTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + AnnotationProcessorTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        setupThreading();
    }

    @Test
    public void testHello() {
        moduleContext = mock(ModuleContext.class);
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        Single<List<Class<?>>> annotatedClasses = annotationProcessor
                .findAnnotatedClasses(null, "com.tracelink.dnp.sdk.annotations.testCases.test1",
                        TLHandler.class, logger);

        annotatedClasses
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(classes -> "TestEventHandler".equals(classes.get(0).getSimpleName()))
                .assertValue(classes -> 1 == classes.size());
    }


    @Test
    public void testLocalizationHandler() {
        moduleContext = mock(ModuleContext.class);
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        Single<List<Class<?>>> annotatedClasses = annotationProcessor
                .findAnnotatedClasses(null, "com.tracelink.dnp.sdk.annotations.testCases.testLocalization",
                        TLHandler.class, logger);

        annotatedClasses
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertNoErrors()
                .assertValue(classes -> "TestLocalizationTestHandler".equals(classes.get(0).getSimpleName()))
                .assertValue(classes -> 1 == classes.size());


        Try<TLHandler> tlEventHandler = AnnotationProcessor.getAnnotation(TestLocalizationTestHandler.class, TLHandler.class);
        Assert.assertTrue("Must have TLHandler disable Translation flag", tlEventHandler.get().disableTranslation());
    }

    @Test
    public void testHelloRecursive() {
        moduleContext = mock(ModuleContext.class);
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader(), moduleContext);
        Single<List<Class<?>>> annotatedClasses = annotationProcessor
                .findAnnotatedClasses(null, "com.tracelink.dnp.sdk.annotations.testCases.testRec",
                        TLHandler.class, logger);

        annotatedClasses
                .test()
                .awaitDone(10, TimeUnit.SECONDS)
                .assertValue(classes -> classes.contains(TestEventHandler2.class))
                .assertValue(classes -> classes.contains(TestEventHandler3.class))
                .assertValue(classes -> 2 == classes.size())
                .assertNoErrors();


        Try<TLHandler> tlEventHandler = AnnotationProcessor.getAnnotation(TestEventHandler2.class, TLHandler.class);
        Assert.assertTrue("Must have TLHandler annotation present", tlEventHandler.isSuccess());
        Assert.assertEquals("app1:testSchemaTestEventHandler2:v1", tlEventHandler.get().input());
        Assert.assertEquals("app1:testSchema-responseTestEventHandler2:v1", tlEventHandler.get().output());

    }

}
