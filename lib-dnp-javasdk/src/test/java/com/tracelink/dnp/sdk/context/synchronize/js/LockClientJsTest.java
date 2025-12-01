package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.synchronize.LeaderElectCollection;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.List;
import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.anyString;

public class LockClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/synchronize/lockClient.js";

    private JsTestEntity jsEntity;

    public LockClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        jsEntity = createEntity();

        ModuleCollection.addItems(moduleContext, new LeaderElectCollection());
    }

    @Test
    public void testAcquire() {
        String testName = "testAcquire";
        String lockName = "|true";
        Single.fromCallable(() -> createEvent(testName, lockName))
                .flatMap(event -> jsEntity.asyncExecute(event))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    if (!res.isEmpty()) {
                        fail(res.getString("error"));
                    }
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify logging
        ArgumentCaptor<String> infoMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(infoMsg.capture());
        List<String> values = infoMsg.getAllValues();
        assertThat(values.get(0), is("Lock acquired"));
        assertThat(values.get(1), is("Lock released"));
    }

    @Test
    public void testAcquireFail() {
        String testName = "testAcquire";
        String lockName = "|false";
        Single.fromCallable(() -> createEvent(testName, lockName))
                .flatMap(event -> jsEntity.asyncExecute(event))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("is-error"), is(true));
                    assertThat(res.containsKey("error-name"), is(true));
                    assertThat(res.containsKey("error"), is(true));
                    assertThat(res.getBoolean("is-error"), is(true));
                    assertThat(res.getString("error-name"), is("java.util.concurrent.TimeoutException"));
                    assertThat(res.getString("error"), startsWith("Timeout waiting for lock "));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify logging
        Mockito.verify(contextLogger, Mockito.never()).info(anyString());
        ArgumentCaptor<String> errMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> errEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger, Mockito.atLeast(1)).error(errMsg.capture(), errEx.capture());
        assertThat(errMsg.getValue(), is("Failed to acquire lock"));
        assertThat(errEx.getValue().getMessage(), startsWith("Timeout waiting for lock "));
    }

    @Test
    public void testAcquirePromise() {
        String testName = "testAcquirePromise";
        String lockName = "|true";
        Single.fromCallable(() -> createEvent(testName, lockName))
                .flatMap(event -> jsEntity.asyncExecute(event))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    if (!res.isEmpty()) {
                        fail(res.getString("error"));
                    }
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify logging
        ArgumentCaptor<String> infoMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(2)).info(infoMsg.capture());
        List<String> values = infoMsg.getAllValues();
        assertThat(values.get(0), is("Lock acquired"));
        assertThat(values.get(1), is("Lock released"));
    }

    @Test
    public void testAcquirePromiseFail() {
        String testName = "testAcquirePromise";
        String lockName = "|false";
        Single.fromCallable(() -> createEvent(testName, lockName))
                .flatMap(event -> jsEntity.asyncExecute(event))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("is-error"), is(true));
                    assertThat(res.containsKey("error-name"), is(true));
                    assertThat(res.containsKey("error"), is(true));
                    assertThat(res.getBoolean("is-error"), is(true));
                    assertThat(res.getString("error-name"), is("java.util.concurrent.TimeoutException"));
                    assertThat(res.getString("error"), startsWith("Timeout waiting for lock "));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify logging
        Mockito.verify(contextLogger, Mockito.never()).info(anyString());
        ArgumentCaptor<String> errMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> errEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(contextLogger, Mockito.atLeast(1)).error(errMsg.capture(), errEx.capture());
        assertThat(errMsg.getValue(), is("Failed to acquire lock"));
        assertThat(errEx.getValue().getMessage(), startsWith("Timeout waiting for lock "));
    }

    private String createEvent(String testName, String lockName) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "lockName", lockName);

        return Json.encode(event).orElse("");
    }
}
