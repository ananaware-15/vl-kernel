package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.Events;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TLPolicyLoader {

    private static Logger logger = LoggerFactory.getLogger(TLPolicyLoader.class);
    private static TLPolicyLoader tlPolicyLoader = null;
    private static TLOpaClient opaClient = null;
    private static Vertx vertx = null;
    private static Context context;
    private static Events eventbus = null;
    private static Map<String, Integer> curPolicyFullNameDataVersionMap = new HashMap<>();
    private List<EventHandlerData> handlersList;
    private String manifestGovernedByPolicyQuery;
    private static final String AUTHZ_SERVICE_APPNAME = "authorization-manager";
    private static final String QUERY_POLICY_REQUEST = "query-policy";
    private static final String QUERY_POLICY_VERSION = "v1";
    private static final String EVENT_DIVIDER = ":";

    private TLPolicyLoader(Context con, Vertx ver, Integer opaClientPort,List<EventHandlerData> handlers) {
        vertx = ver;
        opaClient = new TLOpaClient(opaClientPort, vertx);
        context = con;
        eventbus = context.client().events();
        this.handlersList = handlers;
    }

    /**
     * get instance of initialized policy loader
     * @return policyLoader instance
     */
    public TLPolicyLoader getInstance() {
        if (tlPolicyLoader == null) {
            throw new AssertionError("You have to init first");
        }
        return tlPolicyLoader;
    }

    /**
     * init policyLoader by setting context
     * @param context - The context for init
     * @param vertx - The vertx
     * @param opaClientPort - The port number of opa web client
     * @param data - EventHandler data a instance of handler
     * @return policyLoader instance
     */
    public static TLPolicyLoader init(Context context, Vertx vertx, Integer opaClientPort,List<EventHandlerData> data) {
        tlPolicyLoader = new TLPolicyLoader(context, vertx, opaClientPort,data);
        return tlPolicyLoader;
    }

    /**
     * Get list of policy that end with specific name
     * @param policyName specific policy name
     * @return list of policy that end with specific name
     */
    public static List<String> searchPolicyEndWith(String policyName) {
        //TODO: this mapping might change during the future impl of policyLoader
        // but there should be a function that supports "searchPolicyEndWith" feature
        return curPolicyFullNameDataVersionMap
                .keySet()
                .stream()
                .filter(fullPolicyName -> fullPolicyName.endsWith(policyName))
                .collect(Collectors.toList());
    }

    private void initialPolicyLoading() {
        for(EventHandlerData handler:  handlersList) {
            List<ModuleContext.ModuleVerticleConfig> moduleVerticleConfig = handler.getModuleContext().getConfigs();
            for(ModuleContext.ModuleVerticleConfig config: moduleVerticleConfig) {
                if(config.getName()!= null && config.getName().equalsIgnoreCase("manifestID")) {
                    // search for the manifestGovernedByPolicy relationship
                    loadPoliciesForManifest(config.getValue());
                }
            }
        }
    }

    private void
    loadPoliciesForManifest(String manifestVersionId) {
        manifestGovernedByPolicyQuery = String.format("{\"predicates\":[{\"type\":\"PREDICATE\",\"logicalOperator\":"
                + "\"TRUE\",\"clauses\":[{\"type\":\"TERM\",\"comparisonOperator\":\"EQ\",\"schemaId\":"
                + "\"authorization-manager:manifestGovernedByPolicy:v1.json\",\"attributeName\":\"indexFromId\"," +
                "\"constants\":[\"%s\"]}]}],"
                + "\"maximumResults\":1000,\"pagingInfo\":\"\",\"keyFormat\":\"OBJECT_ID\"}", manifestVersionId);
    }


}
