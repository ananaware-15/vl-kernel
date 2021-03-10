package com.tracelink.dnp.sdk.handlers.events;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import io.vertx.core.json.Json;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.mockito.Mock;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.powermock.api.mockito.PowerMockito.mock;

@SuppressWarnings({"unchecked"})
@PrepareForTest({ApplicationHealthCheck.class})
public class ProcessorTestBase extends ContextTestHelper {

    protected static final long TIMEOUT = 10000;
    protected static final String APP_NAME = "foo";
    protected static final String PROCESS_NETWORK_ID = uuid();
    protected static final String PARTNER_NETWORK_NODE_ID = uuid();
    protected static final String BUSINESS_OBJECT_TYPE_ID = uuid();
    protected ErrorHandlingUtils errorHandlingUtils;
    protected JsonObject defaultConfig;

    @Mock
    protected ContextLogger contextLogger;

    @Mock
    protected ModuleContext moduleContext;

    @Mock
    protected Vertx vertx;

    @Mock
    protected EventBus eventBus;
    
    @Mock
    protected TLOpaClient opaClient;

    @Mock
    protected TLPolicyLoader policyLoader;

    @Spy
    protected Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
        memcachedClientDelegateMap = Maps.newConcurrentMap();

    protected VaultKeyLoader vaultKeyLoader;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        PowerMockito.mockStatic(ApplicationHealthCheck.class);
        PowerMockito.when(ApplicationHealthCheck.isHealthy(anyInt())).thenReturn(true);
        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", APP_NAME);

        contextLogger = mock(ContextLogger.class);
        moduleContext = mock(ModuleContext.class);
        errorHandlingUtils = new ErrorHandlingUtils();

        vertx = mock(Vertx.class);
        eventBus = mock(EventBus.class);
        policyLoader = mock(TLPolicyLoader.class);
        PowerMockito.when(vertx.eventBus()).thenReturn(eventBus);
        
        opaClient = mock(TLOpaClient.class);

        vaultKeyLoader = mock(VaultKeyLoader.class);

        defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        TLDBDelegatorsCache.getInstance().init(vertx);
        ProcessorTestHelper.init(vertx, defaultConfig, vaultKeyLoader, opaClient, memcachedClientDelegateMap);

    }

    protected Message<String> buildMockEvent(String eventName, String eventBody) {
        return buildMockEvent(eventName, eventBody, "headerJson");
    }

    protected Message<String> buildMockEvent(String eventName, String eventBody, boolean withLicensePlate) {
        return buildMockEvent(eventName, eventBody, "headerJson", withLicensePlate);
    }

    protected Message<String> buildMockEvent(String eventName, String eventBody, String headerFieldName) {
        return buildMockEvent(eventName, eventBody, headerFieldName, true);
    }

    protected Message<String> buildMockEvent(String eventName,
                                             String eventBody,
                                             String headerFieldName,
                                             boolean withLicensePlate) {

        HeadersInternalRequestHeaderV2 header = buildHeader(eventName, withLicensePlate);

        String headerStr = Json.encode(header);
        MultiMap headerMap = MultiMap.caseInsensitiveMultiMap();
        headerMap.add(headerFieldName, headerStr);

        Message<String> event = mock(Message.class);
        PowerMockito.when(event.headers()).thenReturn(headerMap);
        PowerMockito.when(event.body()).thenReturn(eventBody);
        return event;
    }

    protected HeadersInternalRequestHeaderV2 buildHeader(String eventName, boolean withLicensePlate) {
        HeaderContextV2 headerContext = new HeaderContextV2()
                .withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(uuid())
                .withPublisher(uuid())
                .withAppName(APP_NAME)
                .withTimestamp(utcNow());

        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                .withEventName(eventName)
                .withDataspace("default")
                .withProcessNetworkId(PROCESS_NETWORK_ID)
                .withPartnerNetworkNodeId(PARTNER_NETWORK_NODE_ID)
                .withBusinessObjectTypeId(BUSINESS_OBJECT_TYPE_ID)
                .withContext(headerContext)
                .withProcessNetworkId("pnid");

        if (withLicensePlate) {
            header.withLicensePlate("XXYY");
        }

        return header;
    }
}
