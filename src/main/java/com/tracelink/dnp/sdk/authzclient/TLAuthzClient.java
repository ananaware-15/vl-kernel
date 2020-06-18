package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.UnsupportedJwtException;
import io.jsonwebtoken.security.SignatureException;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.security.PublicKey;

public class TLAuthzClient implements AuthzClient {
    private final TLOpaClient opaClient;
    private final ContextLogger defaultLogger;
    private PolicyClient policyClient;
    private RxPolicyClient rxPolicyClient;

    /**
     * Construct TLAuthzClient.
     *
     * @param vertx  - vertx from application
     * @param logger - logger
     */
    public TLAuthzClient(Vertx vertx, ContextLogger logger) {
        this.defaultLogger = logger;
        this.opaClient = new TLOpaClient(OpaConfigurationConstants.OPA_CLIENT_PORT, vertx);

    }

    /**
     * Initialize the TLAuthzClient.
     *
     * @param jwtAuthzToken - AuthZ token from incoming request
     * @param src           - Source method
     * @return This client, for chaining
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
     * Get Non-Reactive policy client.
     *
     * @return non reactive policy Client
     */
    @Override
    public PolicyClient policyClient() {
        return policyClient;
    }

    /**
     * Get Reactive policy client.
     *
     * @return Rx policy Client
     */
    @Override
    public RxPolicyClient rxPolicyClient() {
        return rxPolicyClient;
    }

    private Try<String> validateAndDecodeToken(String jwtAuthzToken) {
        return VaultKeyLoader.getInstance().getPublicKey()
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken, pk))
                .recoverWith(ex -> {
                    defaultLogger.error("Failed to validate and decode token", ex);
                    if (ex instanceof InternalKeyMismatchException) {
                        return validateAndDecodeTokenRetry(jwtAuthzToken);
                    } else {
                        return Try.failure(ex);
                    }
                });
    }

    private Try<String> validateAndDecodeToken(String jwtAuthzToken, PublicKey publicKey) {
        defaultLogger.debug("validateAndDecodeToken(): {}", jwtAuthzToken);
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return Try.success(new JsonObject().toString());
        }

        return Try.ofNullable(publicKey)
                .mapTry(pk -> Jwts.parser().setSigningKey(pk).parseClaimsJws(jwtAuthzToken).getBody())
                .mapException(this::mapDecodeExceptions)
                .mapTry(x -> JsonObject.mapFrom(x).toString());
    }

    private Try<String> validateAndDecodeTokenRetry(String jwtAuthzToken) {
        return VaultKeyLoader.getInstance().reloadSecretFromVault()
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken, pk));
    }

    private Throwable mapDecodeExceptions(Throwable throwable) {
        if (throwable instanceof ExpiredJwtException) {
            return new UnauthorizedException("Authorization token expired", throwable);
        } else if (throwable instanceof SignatureException || throwable instanceof UnsupportedJwtException) {
            return new InternalKeyMismatchException("PublicKey mismatch decoding token", throwable);
        } else if (throwable instanceof JwtException || throwable instanceof ClassCastException) {
            return new UnauthorizedException("Invalid Authz Token in request", throwable);
        } else {
            return throwable;
        }
    }
}