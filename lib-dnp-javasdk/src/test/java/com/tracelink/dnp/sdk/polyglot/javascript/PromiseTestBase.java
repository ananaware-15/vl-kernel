package com.tracelink.dnp.sdk.polyglot.javascript;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotExecutor;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.PolyglotTestBase;
import com.tracelink.dnp.sdk.polyglot.annotations.PolyglotHostObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vavr.control.Try;
import org.graalvm.polyglot.HostAccess;
import org.junit.After;
import org.junit.Before;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.List;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class PromiseTestBase<T> extends PolyglotTestBase {

    protected static final Class<? extends Throwable> EXCEPTION_CLASS = BadRequestException.class;
    protected static final String EXPECTED_ERROR = "Expected error";

    private static final String TEST_FILE_NAME = "promise-tests.js";

    protected PolyglotContext context;
    protected PolyglotSource source;
    protected PolyglotExecutor executor;

    private PolyglotEngine engine;

    protected PromiseTestBase() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/promise"));
    }

    @Before
    public void beforeEach() {
        super.beforeEach();

        engine = createEngine();
        context = engine.newContext(logger);

        source = createSource();
        executor = createExecutor();
    }

    @After
    public void afterEach() {
        close(context);
        close(engine);
    }

    protected void testError(String function, BaseTestContext<T> testContext) {
        executor.execute(context, source, logger, 0, function, testContext)
                .test()
                .awaitCount(1)
                .assertError(EXCEPTION_CLASS)
                .assertError(ex -> ex.getMessage().equals(EXPECTED_ERROR));

        List<String> logs = captureLogs(3, function);
        assertThat(logs.get(0), is(String.format("Error (true): %s: %s", EXCEPTION_CLASS.getSimpleName(), EXPECTED_ERROR)));
        assertThat(logs.get(1), containsString(function + " (" + TEST_FILE_NAME + ":"));
    }

    protected PolyglotSource createSource() {
        return super.createCachedSource(TEST_FILE_NAME);
    }

    protected List<String> captureLogs(int times, String testName) {
        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(times)).warn(logMsg.capture());
        List<String> logs = logMsg.getAllValues();
        assertThat(logs.get(0), is(testName));
        return logs.subList(1, logs.size());
    }

    private void close(AutoCloseable closeable) {
        Try.run(closeable::close)
                .onFailure(Throwable::printStackTrace);
    }

    @PolyglotHostObject
    public static class BaseTestContext<T> {
        protected final PolyglotContext context;
        protected final ContextLogger logger;
        private final Class<? extends Throwable> exceptionClass;
        private final String exceptionText;

        public BaseTestContext(PolyglotContext context, ContextLogger logger) {
            this(context, logger, null, null);
        }

        public BaseTestContext(PolyglotContext context,
                               ContextLogger logger,
                               Class<? extends Throwable> exceptionClass,
                               String exceptionText) {
            this.context = context;
            this.logger = logger;
            this.exceptionClass = exceptionClass;
            this.exceptionText = exceptionText;
        }

        @HostAccess.Export
        public void log(String message) {
            logger.warn(message);
        }

        protected boolean isSuccess() {
            return exceptionClass == null;
        }

        protected Single<T> getError() {
            return Single.error(getException());
        }

        protected Completable getCompletableError() {
            return Completable.error(getException());
        }

        private Throwable getException() {
            try {
                return exceptionClass.getDeclaredConstructor(String.class).newInstance(exceptionText);
            } catch (Exception ex) {
                return ex;
            }
        }
    }
}
