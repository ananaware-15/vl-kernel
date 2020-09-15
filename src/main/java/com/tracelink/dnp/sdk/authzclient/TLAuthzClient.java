package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.AuthzClient;
import com.tracelink.dnp.api.context.PolicyClient;
import com.tracelink.dnp.api.context.RxPolicyClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyClientImpl;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.authzclient.policy.TLRxPolicyClientImpl;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import com.tracelink.dnp.utils.functional.Try;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.UnsupportedJwtException;
import io.jsonwebtoken.security.SignatureException;
import io.reactivex.Maybe;
import io.reactivex.MaybeSource;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.StringUtils;

import java.security.PublicKey;

public class TLAuthzClient implements AuthzClient {
    private final TLOpaClient opaClient;
    private final ContextLogger defaultLogger;
    private PolicyClient policyClient;
    private RxPolicyClient rxPolicyClient;
    private VaultKeyLoader vaultKeyLoader;
    private TLPolicyLoader policyLoader;

    /**
     * Constructor initialize values
     * @param logger logger
     * @param builder builder
     */
    public TLAuthzClient(ContextLogger logger, DnpContextBuilder builder) {
        this.defaultLogger = logger;
        this.opaClient = builder.getOpaClient();
        this.vaultKeyLoader = builder.getVaultKeyLoader();
        this.policyLoader = builder.getPolicyLoader();
    }

    /**
     * Initialize the TLAuthzClient.
     *
     * @param jwtAuthzToken - AuthZ token from incoming request
     * @param src           - Source method
     * @return This client, for chaining
     */
    public Maybe<TLAuthzClient> initialize(String jwtAuthzToken, String src) {
        return validateAndDecodeToken(jwtAuthzToken)
                .doOnSuccess(authzToken -> {
                    policyClient = new TLPolicyClientImpl(opaClient, policyLoader, authzToken, src, defaultLogger);
                    rxPolicyClient = new TLRxPolicyClientImpl(opaClient, policyLoader, authzToken, src, defaultLogger);
                })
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

    private Maybe<String> validateAndDecodeToken(String jwtAuthzToken) {
        // NOTE: Required to handle cases where we do not have a AuthZ token.
        // OPA will attempt to use this empty Json Object and should reject any user activity.
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return Maybe.just(new JsonObject().toString());
        }

        return vaultKeyLoader.getPublicKey().toMaybe()
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken, pk))
                .onErrorResumeNext(ex -> {
                    defaultLogger.error("Failed to validate and decode token", ex);
                    if (ex instanceof InternalKeyMismatchException) {
                        return validateAndDecodeTokenRetry(jwtAuthzToken);
                    } else {
                        return Maybe.error(ex);
                    }
                });
    }

    private Maybe<String> validateAndDecodeToken(String jwtAuthzToken, PublicKey publicKey) {
        return Try.ofNullable(publicKey).toMaybe()
                .map(pk -> Jwts.parser().setSigningKey(pk).parseClaimsJws(jwtAuthzToken).getBody())
                .onErrorResumeNext(this::mapDecodeExceptions)
                .map(x -> JsonObject.mapFrom(x).toString());
    }

    private Maybe<String> validateAndDecodeTokenRetry(String jwtAuthzToken) {
        return vaultKeyLoader.loadSecretFromVault().toMaybe()
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken, pk));
    }

    private MaybeSource<? extends Claims> mapDecodeExceptions(Throwable throwable) {
        if (throwable instanceof ExpiredJwtException) {
            return Maybe.error(new UnauthorizedException("Authorization token expired", throwable));
        } else if (throwable instanceof SignatureException || throwable instanceof UnsupportedJwtException) {
            return Maybe.error(new InternalKeyMismatchException("PublicKey mismatch decoding token", throwable));
        } else if (throwable instanceof JwtException || throwable instanceof ClassCastException) {
            return Maybe.error(new UnauthorizedException("Invalid Authz Token in request", throwable));
        } else {
            return Maybe.error(throwable);
        }
    }
}