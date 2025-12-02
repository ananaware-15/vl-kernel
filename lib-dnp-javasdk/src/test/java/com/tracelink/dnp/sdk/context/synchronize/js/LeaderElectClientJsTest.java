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

public class LeaderElectClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/synchronize/leaderElectClient.js";

    private JsTestEntity jsEntity;

    public LeaderElectClientJsTest() {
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
        String leaderName = ":100:true";
        Single.fromCallable(() -> createEvent(testName, leaderName))
                .flatMap(event -> jsEntity.asyncExecute(event))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.getBoolean("leaderBeforeClose"), is(true));
                    assertThat(res.getBoolean("leaderAfterClose"), is(false));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify callbacks were able to access the context logger
        ArgumentCaptor<String> infoMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger, Mockito.times(4)).info(infoMsg.capture());
        List<String> values = infoMsg.getAllValues();
        assertThat(values.get(0), is("Listener 1"));
        assertThat(values.get(1), is("Listener 2"));
        assertThat(values.get(2), is("onAcquired " + leaderName));
        assertThat(values.get(3), is("onLost " + leaderName));
    }

    private String createEvent(String testName, String leaderName) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "leaderName", leaderName);

        return Json.encode(event).orElse("");
    }
}
