package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.junit.Before;
import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class PolyglotInteropBuilderTest extends PolyglotTestBase {

    private ContextLogger logger;
    private PolyglotContext context;

    public PolyglotInteropBuilderTest() {
        super(BASE_ROOT_DIRECTORY);
    }

    @Before
    public void beforeEach() {
        super.beforeEach();

        logger = UnitTestUtils.createUnitTestLogger(getClass());
        context = createEngine().newContext(logger);
    }

    @Test
    public void testBuild() {
        PolyglotInterop interop = PolyglotInterop.builder()
                .withLanguage(Language.JavaScript)
                .withLogger(logger)
                .withContext(context)
                .build();
        assertThat(interop, is(notNullValue()));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBuildNoLanguage() {
        PolyglotInterop.builder()
                .withLogger(logger)
                .withContext(context)
                .build();
    }
}
