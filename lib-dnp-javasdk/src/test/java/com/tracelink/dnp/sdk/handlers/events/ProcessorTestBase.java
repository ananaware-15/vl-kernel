package com.tracelink.dnp.sdk.handlers.events;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.worldview.TLDBDelegatorsCache;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wvcache.WVCacheConfigurationSettings;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.eventbus.Message;
import org.junit.Before;
import org.mockito.Spy;
import org.powermock.api.mockito.PowerMockito;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.powermock.api.mockito.PowerMockito.mock;

@SuppressWarnings({"unchecked"})
public class ProcessorTestBase extends ContextTestHelper {

    protected static final long TIMEOUT = 10000;
    protected static final String APP_NAME = "foo";
    protected static final String PROCESS_NETWORK_ID = uuid();
    protected static final String PARTNER_NETWORK_NODE_ID = uuid();
    protected static final String BUSINESS_OBJECT_TYPE_ID = uuid();
    protected static final String SERVICE_ID = uuid();
    protected static final String SUBSCRIPTION_TOPIC_NAME = "gql-sub-topic";
    protected ErrorHandlingUtils errorHandlingUtils;
    protected JsonObject defaultConfig;

    @Spy
    protected Map<WVCacheConfigurationSettings, MemcachedClientDelegate>
            memcachedClientDelegateMap = Maps.newConcurrentMap();

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getValue(eq("ENABLE_RATE_LIMITING"), anyBoolean())).thenReturn(false);

        io.vertx.core.json.JsonObject jsonObject = new io.vertx.core.json.JsonObject();
        jsonObject.put("deploymentName", "dep1");
        jsonObject.put("provider", "tracelink");
        jsonObject.put("moduleName", "module-unit-test");
        jsonObject.put("buildName", "build1");
        jsonObject.put("appName", APP_NAME);

        errorHandlingUtils = new ErrorHandlingUtils();

        defaultConfig = new JsonObject();
        defaultConfig.put("initialOwner", "test");
        defaultConfig.put("initialInternalDataSpace", "test");
        defaultConfig.put("initialOutboundDataSpace", "test");

        TLDBDelegatorsCache.getInstance().init(vertx);
        ProcessorTestHelper.init(vertx,
                defaultConfig,
                vaultKeyLoader,
                PowerMockito.mock(PolicyVerifier.class),
                PowerMockito.mock(PrefixLookupManager.class),
                memcachedClientDelegateMap,
                moduleContext);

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
                .withServiceId(SERVICE_ID)
                .withSubscriptionTopicName(SUBSCRIPTION_TOPIC_NAME)
                .withContext(headerContext);

        if (withLicensePlate) {
            header.withLicensePlate("XXYY");
        }

        return header;
    }
}
