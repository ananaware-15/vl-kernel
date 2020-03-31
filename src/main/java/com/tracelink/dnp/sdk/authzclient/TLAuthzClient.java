package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwt;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;

public class TLAuthzClient implements AuthzClient {
    private PolicyClient policyClient;
    private RxPolicyClient rxPolicyClient;
    private TLOpaClient opaClient;
    private static final int OPA_CLIENT_PORT = 8181;


    /**
     * Constructor initialize values
     * @param vertx vertx from application
     * @param src source method
     * @param jwtAuthzToken authz token from incoming request
     */
    public TLAuthzClient(Vertx vertx, String jwtAuthzToken, String src) {
        opaClient = new TLOpaClient(OPA_CLIENT_PORT, vertx);
        String authzToken = decodeAuthzToken(jwtAuthzToken);
        policyClient = new TLPolicyClientImpl(opaClient, authzToken, src);
        rxPolicyClient = new TLRxPolicyClientImpl(opaClient, authzToken, src);

    }

    /**
     * Get Non-Reactive policy client
     *
     * @return non reactive policy Client
     */

    @Override
    public PolicyClient policyClient() {
        return policyClient;
    }

    /**
     * Get Reactive policy client
     *
     * @return Rx policy Client
     */
    @Override
    public RxPolicyClient rxPolicyClient() {
        return rxPolicyClient;
    }

    private String decodeAuthzToken(String jwtAuthzToken) {
        if (jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return new JsonObject().toString();
        }
        //TODO: get certificate and decode authz token into plain text
        String[] splitToken = jwtAuthzToken.split("\\.");
        String unsignedToken = splitToken[0] + "." + splitToken[1] + ".";
        Jwt<?, ?> jwt = Jwts.parser().parse(unsignedToken);
        Claims claims = (Claims) jwt.getBody();
        return JsonObject.mapFrom(claims).toString();
    }
}
