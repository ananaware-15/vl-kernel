package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

public class PolyglotFeatureFlagClientProviderTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/featureflags/polyglotFeatureFlagClientProviderTest.js";
    private static final String TEST_NAME_FIELD = "test";
    private static final boolean IS_EXIST = true;
    private FeatureFlagClientProvider featureFlagClientProvider;
    private JsTestEntity jsEntity;

    public PolyglotFeatureFlagClientProviderTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        FeatureFlagClient featureFlagClient = Mockito.mock(FeatureFlagClient.class);
        Mockito.when(featureFlagClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenAnswer(inv -> {
            boolean value = inv.getArgument(1);
            return !value;
        });
        Mockito.when(featureFlagClient.isExist(any(DnpContextRx.class), anyString())).thenReturn(IS_EXIST);

        featureFlagClientProvider = Mockito.mock(FeatureFlagClientProvider.class);
        Mockito.when(featureFlagClientProvider.createRx(any())).thenReturn(Single.just(featureFlagClient));
        PolyglotFeatureFlagClientProvider.setFeatureFlagClientProvider(featureFlagClientProvider);

        jsEntity = createEntity();
    }

    @Test
    public void testInitializeSuccess() throws NoSuchFieldException, IllegalAccessException {
        String testName = "initialize";
        asyncExecute(testName)
                .map(json -> {
                    assertThat(json.getBoolean("success"), is(true));
                    return json;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify the PolyglotFeatureFlagClientProvider has a featureFlagClient now
        var field = PolyglotFeatureFlagClientProvider.class.getDeclaredField("featureFlagClient");
        field.setAccessible(true);
        var client = field.get(null);
        assertThat(client, is(notNullValue()));
    }

    @Test
    public void testInitializeFailure() throws NoSuchFieldException, IllegalAccessException{
        var ex = new InternalServerErrorException("Expected");
        Mockito.when(featureFlagClientProvider.createRx(any())).thenReturn(Single.error(ex));

        String testName = "initialize";
        asyncExecute(testName)
                .map(json -> {
                    assertThat(json.getBoolean("success"), is(false));
                    return json;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Verify the PolyglotFeatureFlagClientProvider does not have a featureFlagClient now
        var field = PolyglotFeatureFlagClientProvider.class.getDeclaredField("featureFlagClient");
        field.setAccessible(true);
        var client = field.get(null);
        assertThat(client, is(nullValue()));
    }

    @Test
    public void testCheckSuccess() {
        String testName = "check";
        String flag = "feature-flag";
        boolean defaultValue = true;
        JsonObject jsonObject = new JsonObject()
                .put(TEST_NAME_FIELD, testName)
                .put("key", flag)
                .put("defaultValue", defaultValue);

        asyncExecute("initialize")
                .flatMap(ign -> asyncExecute(jsonObject))
                .map(json -> {
                    assertThat(json.getBoolean("success"), is(true));
                    assertThat(json.getBoolean("result"), is(!defaultValue));
                    return json;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    /**
     * Call to check() without first calling initialize()
     */
    @Test
    public void testCheckFailureNotInitialized() {
        String testName = "check";
        String flag = "feature-flag";
        boolean defaultValue = true;
        JsonObject jsonObject = new JsonObject()
                .put(TEST_NAME_FIELD, testName)
                .put("key", flag)
                .put("defaultValue", defaultValue);

        asyncExecute(jsonObject)
                .map(json -> {
                    assertThat(json.getBoolean("success"), is(false));
                    assertThat(json.getString("name"), is("BadRequestException"));
                    assertThat(json.getString("message"), is("Feature Flag client not initialized"));
                    return json;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void testIsExistSuccess() {
        String testName = "isExist";
        String flag = "feature-flag";
        JsonObject jsonObject = new JsonObject()
                .put(TEST_NAME_FIELD, testName)
                .put("key", flag);

        asyncExecute("initialize")
                .flatMap(ign -> asyncExecute(jsonObject))
                .map(json -> {
                    assertThat(json.getBoolean("success"), is(true));
                    assertThat(json.getBoolean("result"), is(IS_EXIST));
                    return json;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    /**
     * Call to isExist() without first calling initialize()
     */
    @Test
    public void testIsExistFailureNotInitialized() {
        String testName = "isExist";
        String flag = "feature-flag";
        JsonObject jsonObject = new JsonObject()
                .put(TEST_NAME_FIELD, testName)
                .put("key", flag);

        asyncExecute(jsonObject)
                .map(json -> {
                    assertThat(json.getBoolean("success"), is(false));
                    assertThat(json.getString("name"), is("BadRequestException"));
                    assertThat(json.getString("message"), is("Feature Flag client not initialized"));
                    return json;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private Single<JsonObject> asyncExecute(String testName) {
        JsonObject jsonObject = new JsonObject().put(TEST_NAME_FIELD, testName);
        return asyncExecute(jsonObject);
    }

    private Single<JsonObject> asyncExecute(JsonObject jsonObject) {
        return jsEntity.asyncExecute(jsonObject.toString())
                .flatMap(resp -> JsonObject.fromJson(resp).toSingle());
    }
}
