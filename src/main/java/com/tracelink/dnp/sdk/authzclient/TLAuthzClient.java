package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.security.PublicKey;
import java.util.Optional;

public class TLAuthzClient implements AuthzClient {
    private PolicyClient policyClient;
    private RxPolicyClient rxPolicyClient;
    private TLOpaClient opaClient;
    private ContextLogger defaultLogger;
    private PublicKey publicKey;

    /**
     * Constructor initialize values
     * @param vertx vertx from application
     * @param src source method
     * @param jwtAuthzToken authz token from incoming request
     * @param logger logger
     * @param appName current appName
     */
    public TLAuthzClient(Vertx vertx, String jwtAuthzToken, String src, ContextLogger logger, String appName) {
        this.defaultLogger = logger;
        opaClient = new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, vertx);
        String authzToken = validateAndDecodeToken(jwtAuthzToken);
        policyClient = new TLPolicyClientImpl(opaClient, authzToken, src, logger, appName);
        rxPolicyClient = new TLRxPolicyClientImpl(opaClient, authzToken, src, logger, appName);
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

    private String validateAndDecodeToken(String jwtAuthzToken) {
        defaultLogger.debug("validateAndDecodeToken(): {}", jwtAuthzToken);
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return new JsonObject().toString();
        }
        publicKey = Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                .orElseThrow(() -> new IllegalArgumentException("Public key not found"));

        Claims claims = Jwts.claims();
        try {
            claims = Jwts.parser().setSigningKey(publicKey).parseClaimsJws(jwtAuthzToken).getBody();
        } catch (ExpiredJwtException e) {
            defaultLogger.error("issued at " + claims.getIssuedAt() + "expiry time: " + claims.getExpiration(), e);
            throw new UnauthorizedException("Authorization token expired");
        } catch (JwtException | ClassCastException e) {
            defaultLogger.error("Failed to parse the token: ", e);
            throw new UnauthorizedException("Invalid Authz Token in request");
        }
        return JsonObject.mapFrom(claims).toString();
    }
}