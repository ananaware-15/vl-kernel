package com.tracelink.dnp.sdk.context.secret.js;

import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class SecretClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/secret/secretClientTest.js";
    private static final String SECRET_PATH = "the/path";
    private static final String SECRET_KEY = "theKey";
    private static final String SECRET_RESULT = "super-secret-value";

    private final AtomicInteger getGlobalCount = new AtomicInteger(0);
    private final AtomicInteger getSecretCount = new AtomicInteger(0);
    private final AtomicInteger createSecretCount = new AtomicInteger(0);
    private final AtomicInteger updateSecretCount = new AtomicInteger(0);
    private final AtomicInteger deleteSecretCount = new AtomicInteger(0);
    private JsTestEntity jsEntity;

    public SecretClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + SecretClientJsTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + SecretClientJsTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        setupMocks(vaultClient);

        jsEntity = createEntity();

        getGlobalCount.set(0);
        getSecretCount.set(0);
        createSecretCount.set(0);
        updateSecretCount.set(0);
        deleteSecretCount.set(0);
    }

    @Test
    public void testGetGlobalSecret() {
        String testName = "testGetGlobalSecret";
        testWithValidKey(testName);
        testWithInvalidKey(testName);
        assertThat(getGlobalCount.get(), is(2));
    }

    @Test
    public void testGetSecret() {
        String testName = "testGetSecret";
        testWithValidKey(testName);
        testWithInvalidKey(testName);
        assertThat(getSecretCount.get(), is(2));
    }

    @Test
    public void testCreateSecret() {
        String testName = "testCreateSecret";
        testWithValidKey(testName);
        testWithInvalidKey(testName);
        assertThat(createSecretCount.get(), is(2));
    }

    @Test
    public void testUpdateSecret() {
        String testName = "testUpdateSecret";
        testWithValidKey(testName);
        testWithInvalidKey(testName);
        assertThat(updateSecretCount.get(), is(2));
    }

    @Test
    public void testDeleteSecret() {
        String testName = "testDeleteSecret";
        testWithValidKey(testName);
        testWithInvalidKey(testName);
        assertThat(deleteSecretCount.get(), is(2));
    }

    private void testWithValidKey(String testName) {
        Single.just(testName)
                .flatMap(name -> jsEntity.asyncExecute(createEvent(name)))
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.containsKey("result"), is(true));
                    assertThat(res.getString("result"), is(SECRET_RESULT));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();

    }

    private void testWithInvalidKey(String testName) {
        Single.just(testName)
                .flatMap(name -> jsEntity.asyncExecute(createEvent(name, SECRET_KEY + ".foo")))
                .test()
                .awaitCount(1)
                .assertError(NotFoundException.class);
    }

    @SuppressWarnings("deprecation")
    private void setupMocks(VaultClient secretClient) {
        PowerMockito.when(secretClient.getGlobalSecret(anyString(), anyString())).thenAnswer(inv -> {
            getGlobalCount.incrementAndGet();
            String path = inv.getArgument(0);
            String key = inv.getArgument(1);
            return (SECRET_PATH.equals(path) && SECRET_KEY.equals(key))
                    ? Single.just(SECRET_RESULT)
                    : Single.error(new NotFoundException("Invalid path/key"));
        });

        PowerMockito.when(secretClient.getSecret(anyString(), anyString())).thenAnswer(inv -> {
            getSecretCount.incrementAndGet();
            String path = inv.getArgument(0);
            String key = inv.getArgument(1);
            return (SECRET_PATH.equals(path) && SECRET_KEY.equals(key))
                    ? Single.just(SECRET_RESULT)
                    : Single.error(new NotFoundException("Invalid path/key"));
        });

        PowerMockito.when(secretClient.createSecret(anyString(), anyString(), anyString())).thenAnswer(inv -> {
            createSecretCount.incrementAndGet();
            String path = inv.getArgument(0);
            String key = inv.getArgument(1);
            String val = inv.getArgument(2);
            return (SECRET_PATH.equals(path) && SECRET_KEY.equals(key))
                    ? Single.just(val)
                    : Single.error(new NotFoundException("Invalid path/key"));
        });

        PowerMockito.when(secretClient.updateSecret(anyString(), anyString(), anyString())).thenAnswer(inv -> {
            updateSecretCount.incrementAndGet();
            String path = inv.getArgument(0);
            String key = inv.getArgument(1);
            String val = inv.getArgument(2);
            return (SECRET_PATH.equals(path) && SECRET_KEY.equals(key))
                    ? Single.just(val)
                    : Single.error(new NotFoundException("Invalid path/key"));
        });

        PowerMockito.when(secretClient.deleteSecret(anyString(), anyString())).thenAnswer(inv -> {
            deleteSecretCount.incrementAndGet();
            String path = inv.getArgument(0);
            String key = inv.getArgument(1);
            return (SECRET_PATH.equals(path) && SECRET_KEY.equals(key))
                    ? Single.just(SECRET_RESULT)
                    : Single.error(new NotFoundException("Invalid path/key"));
        });
    }

    private String createEvent(String testName) {
        return createEvent(testName, SECRET_KEY);
    }

    private String createEvent(String testName, String key) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "path", SECRET_PATH,
                "key", key,
                "value", SECRET_RESULT
        );

        return Json.encode(event).orElse("");
    }
}
