package com.tracelink.dnp.sdk.authzclient.policy;

import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.Events;
import com.tracelink.dnp.api.database.result.Metadata;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.ReadResultEntry;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.authorizationmanager.manifestgovernedbypolicyv1.AuthorizationManagerManifestGovernedByPolicyV1;
import com.tracelink.dnp.pojos.authorizationmanager.querymanifestgovernedbypolicyresponsev1.AuthorizationManagerQueryManifestGovernedByPolicyResponseV1;
import com.tracelink.dnp.pojos.authorizationmanager.querymanifestgovernedbypolicyresponsev1.Document;
import com.tracelink.dnp.pojos.authorizationmanager.querymanifestgovernedbypolicyresponsev1.Payload;
import com.tracelink.dnp.pojos.authorizationmanager.querymanifestgovernedbypolicyv1.AuthorizationManagerQueryManifestGovernedByPolicyV1;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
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
    private static final String AUTHZ_SERVICE_APPNAME = "authorization-manager";
    private static final String QUERY_MANIFEST_POLICY = "authorization-manager:query-manifestGovernedByPolicy:v1";
    private static String applicationId;

    private TLPolicyLoader(Context con, Vertx ver, Integer opaClientPort,List<EventHandlerData> handlers) {
        vertx = ver;
        opaClient = new TLOpaClient(opaClientPort, vertx);
        context = con;
        eventbus = context.client().events();
        handlersList = handlers;
        applicationId = handlers.get(0).getModuleContext().getApplicationId();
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

    private void buildAllPoliciesList() {
        List<String> policyNames = new ArrayList<>();
        if(handlersList.size() > 0) {
            for (EventHandlerData handler:  handlersList) {
                policyNames.addAll(handler.getApplicationPolicies());
            }
        }
//        initialPolicyLoading(policyNames);
    }
//
//    private void initialPolicyLoading(List<String> policies) {
//        loadPoliciesForApplication(applicationId);
//
//        if(handlersList.size() > 0) {
//            for (EventHandlerData handler:  handlersList) {
//                List<String> manifestList = handler.getModuleContext().getManifestIds();
//                String applicationVersionId =  handler.getModuleContext().getApplicationVersionId();
//                if(manifestList.size()> 0) {
//                    for(String manifestId: manifestList) {
//                        loadPoliciesForManifest(manifestId);
//                    }
//                }
//                else {
//                    if(applicationVersionId != null && applicationVersionId.length()== 0) {
//                        loadPoliciesForApplicationVersion(applicationVersionId);
//                    }
//                }
//            }
//        }
//    }
////
//    private void loadPoliciesForApplicationVersion(String applicationVersionId) {
//        //TODO
//    }
//
//    private static Single<AuthorizationManagerQueryManifestGovernedByPolicyResponseV1>
//    manifestPolicyQuery(AuthorizationManagerQueryManifestGovernedByPolicyV1 query) {
//
//        return Try.of(()-> context.client().events().sendRx(QUERY_MANIFEST_POLICY, context, query,
//                AuthorizationManagerQueryManifestGovernedByPolicyResponseV1.class)
//                .doOnSuccess(res -> {
//                    if (res.getDocuments() != null) {
//                        logger.info("Retrieved " + res.getDocuments().size() + "
//                        policy(s) from authorization-manager");
//                    }
//                })
//                .doOnError(err -> {
//                    logger.error("Error occurred during retrieving policy(s) from authorization-manager. Error: " +
//                            err.getMessage());
//                })
//                .onErrorResumeNext(err -> Single.error(
//                        new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, err.getMessage()))))
//                .getOrElseGet(Single::error);
//    }
//
//
//
//    private void loadPoliciesForApplication(String manifestVersionId) {
//        String appOwnsPolicy = String.format("{\"predicates\":[{\"type\":\"PREDICATE\","
//                + "\"logicalOperator\":"
//                + "\"TRUE\",\"clauses\":[{\"type\":\"TERM\",\"comparisonOperator\":\"EQ\",\"schemaId\":"
//                + "\"authorization-manager:manifestGovernedByPolicy:v1.json\",\"attributeName\":\"indexFromId\","
//                + "\"constants\":[\"%s\"]}]}],"
//                + "\"maximumResults\":1000,\"pagingInfo\":\"\",\"keyFormat\":\"OBJECT_ID\"}", manifestVersionId);
//        Try.of(()->Json.decodeValue(manifestGovernedByPolicyQuery,
//                AuthorizationManagerQueryManifestGovernedByPolicyV1.class))
//                .map(TLPolicyLoader::manifestPolicyQuery)
//                .map(queryResults -> queryResults.map(TLPolicyLoader::parseResult));
//    }
//
//
//
//
//    private static AuthorizationManagerQueryManifestGovernedByPolicyResponseV1 parseResult
//            (AuthorizationManagerQueryManifestGovernedByPolicyResponseV1 response) {
//
//        if(response.getDocuments() != null) {
//
//        }
//
//        return null;
//
//    }
//
//    private void readPoliciesForApplication(String applicationId) {
//
//    }
}
