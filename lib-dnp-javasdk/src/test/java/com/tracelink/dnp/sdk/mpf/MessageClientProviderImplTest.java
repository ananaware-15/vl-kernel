package com.tracelink.dnp.sdk.mpf;

import com.tracelink.dnp.adminutils.mpf.MessageClientProvider;
import com.tracelink.dnp.adminutils.redis.TLRedisClient;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.smclient.rx.VaultKeyLoaderFactory;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.Matchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
@PrepareForTest({VaultKeyLoaderFactory.class})
public class MessageClientProviderImplTest extends ContextTestHelper {

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MessageClientProviderImplTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        TestUtils.setupMicrometerMetrics();
        System.setProperty("local", "true");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MessageClientProviderImplTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        Map<String, Object> moduleConfigMap = Map.of(
                "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID,
                "initialOutboundDataSpace", GlobalConstants.STARTUP_DATASPACE);

        this.moduleContext = ModuleContext.builder()
                .withConfigMap(moduleConfigMap)
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withKernelConfiguration(KernelConfigMonitor.getCurrentConfig())
                .withAppName(DNP_RUNTIME_APP_NAME)
                .withModuleName(String.join(".", DNP_RUNTIME_APP_NAME, DNP_RUNTIME_MODULE_NAME))
                .build();
        VaultKeyLoader loader = TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER;
        PowerMockito.mockStatic(VaultKeyLoaderFactory.class);
        PowerMockito.when(VaultKeyLoaderFactory.getVaultKeyLoader()).thenReturn(Maybe.just(loader));

        PowerMockito.when(RedisClientHolder.getInstance(anyString(), anyInt(), any())).thenCallRealMethod();
        PowerMockito.when(RedisClientHolder.setInstance(anyString(), anyInt(), any(), any())).thenCallRealMethod();
        PowerMockito.when(RedisClientHolder.class, "getKey", anyString(), anyInt(), any()).thenCallRealMethod();
        TLRedisClient tlRedisClient = Mockito.mock(TLRedisClient.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
        Mockito.when(redisClient.init()).thenReturn(Single.just(tlRedisClient));
        RedisClientHolder.setInstance(RedisEnvironment.getRedisAddr(), RedisEnvironment.getRedisPort(), vertx, redisClient);
    }

    @Test
    public void testGetClient() {
        MessageClientProvider provider = new MessageClientProviderImpl();
        provider.getClient()
                .doOnSuccess(client -> assertThat(client, is(notNullValue())))
                .test()
                .assertNoErrors();
    }
}
