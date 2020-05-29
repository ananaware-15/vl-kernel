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
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.vertx.core.json.Json;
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
     * @param logger logger
     */
    public TLAuthzClient(Vertx vertx, ContextLogger logger) {
        this.defaultLogger = logger;
        opaClient = new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, vertx);

    }

    /**
     * Initialize the TLAuthzClient
     * @param jwtAuthzToken authz token from incoming request
     * @param src source method
     * @return The try of the initialized context
     */
    public Try<TLAuthzClient> initialize(String jwtAuthzToken, String src) {
        return validateAndDecodeToken(jwtAuthzToken)
                .onSuccess(authzToken ->
                        policyClient = new TLPolicyClientImpl(opaClient, authzToken, src, defaultLogger))
                .onSuccess(authzToken ->
                        rxPolicyClient = new TLRxPolicyClientImpl(opaClient, authzToken, src, defaultLogger))
                .map(x -> this);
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

    private Try<String> validateAndDecodeToken(String jwtAuthzToken) {
        defaultLogger.debug("validateAndDecodeToken(): {}", jwtAuthzToken);
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return Try.success(new JsonObject().toString());
        }
        var claims = Jwts.claims();
        return Try.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                .onSuccess(x -> publicKey = x)
                .mapTry(x -> Jwts.parser().setSigningKey(publicKey).parseClaimsJws(jwtAuthzToken).getBody())
                .mapException(e -> mapDecodeExceptions(e, claims))
                .mapTry(x -> JsonObject.mapFrom(claims).toString());
    }

    private Throwable mapDecodeExceptions(Throwable throwable, Claims claims) {
        if (throwable instanceof ExpiredJwtException) {
            defaultLogger.error("issued at " + claims.getIssuedAt()
                    + "expiry time: " + claims.getExpiration(), throwable);
            return new UnauthorizedException("Authorization token expired");
        } else if (throwable instanceof JwtException || throwable instanceof ClassCastException) {
            defaultLogger.error("Failed to parse the token: ", throwable);
            return new UnauthorizedException("Invalid Authz Token in request");
        } else {
            return throwable;
        }
    }
}