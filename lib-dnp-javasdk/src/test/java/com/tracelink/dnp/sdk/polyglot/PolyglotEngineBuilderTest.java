package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.adminutils.test.annotations.HostExport;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.lang.annotation.Annotation;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class PolyglotEngineBuilderTest extends PolyglotTestBase {

    private PolyglotEngine engine;

    public PolyglotEngineBuilderTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/simple"));
    }

    @Before
    public void beforeEach() {
        super.beforeEach();
        engine = null;
    }

    @After
    public void afterEach() {
        Optional.ofNullable(engine).ifPresent(PolyglotEngine::close);
    }

    @Test
    public void testBuild() {
        Vertx vertx = Mockito.mock(Vertx.class);
        EngineDebugOptions debugOptions = new EngineDebugOptions();
        List<Class<? extends Annotation>> allowAccess = Collections.singletonList(HostExport.class);

        PolyglotEngineBuilder builder = PolyglotEngine.builder()
                .withLanguage(Language.JavaScript)
                .withVertx(vertx)
                .withLogger(logger)
                .withFileSystem(fileSystem)
                .withMetricRegistry(metricRegistry)
                .withDebugOptions(debugOptions)
                .withAllowAccess(allowAccess);

        assertThat(builder.getLanguage(), is(Language.JavaScript));
        assertThat(builder.getVertx(), is(vertx));
        assertThat(builder.getLogger(), is(logger));
        assertThat(builder.getFileSystem(), is(fileSystem));
        assertThat(builder.getDebugOptions(), is(debugOptions));
        assertThat(builder.getAllowAccess(), is(allowAccess));

        engine = builder.build();
        assertThat(engine, is(notNullValue()));

        AbstractPolyglotEngine abstractPolyglotEngine = (AbstractPolyglotEngine) engine;
        abstractPolyglotEngine.throwIfUninitialized();
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBuildNoLanguage() {
        Vertx vertx = Mockito.mock(Vertx.class);
        PolyglotEngine.builder()
                .withVertx(vertx)
                .withLogger(logger)
                .withFileSystem(fileSystem)
                .build();
    }
}
