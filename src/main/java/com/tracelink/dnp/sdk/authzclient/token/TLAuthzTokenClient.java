package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.authzclient.vault.PublicKeyFactory;
import com.tracelink.dnp.sdk.exceptions.InternalException;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.UnsupportedJwtException;
import io.jsonwebtoken.security.SignatureException;
import org.apache.commons.lang3.StringUtils;

import java.security.PublicKey;

/**
 * The Authorization Token Client.
 */
public class TLAuthzTokenClient {
    static final String NETWORK_NODE_ID = "rootNetworkNodeId";
    static final String COMPANIES = "Companies";
    static final String COMPANY_ID = "id";
    static final String COMPANY_NAME = "name";
    static final String COMPANY_ACTIVE = "active";
    static final String USER = "User";
    static final String USER_ID = "id";
    static final String USER_EMAIL = "email";

    private final ContextLogger defaultLogger;
    private final PublicKeyFactory cachedKeyFactory;
    private final PublicKeyFactory refreshKeyFactory;
    private String userId = StringUtils.EMPTY;
    private String userEmail = StringUtils.EMPTY;
    private String networkNodeId = StringUtils.EMPTY;
    private JsonObject authzClaims = new JsonObject();

    /**
     * Construct TLAuthzTokenClient.
     *
     * @param cachedKeyFactory  - Public key factory that supplies a cached key
     * @param refreshKeyFactory - Public key factory that supplies a refreshed key
     * @param logger            - The context logger
     */
    public TLAuthzTokenClient(PublicKeyFactory cachedKeyFactory,
                              PublicKeyFactory refreshKeyFactory,
                              ContextLogger logger) {
        this.cachedKeyFactory = cachedKeyFactory;
        this.refreshKeyFactory = refreshKeyFactory;
        this.defaultLogger = logger;
    }

    /**
     * Initialize the TLAuthzTokenClient.
     *
     * @param jwtAuthzToken - AuthZ token from incoming request
     * @return This client, for chaining
     */
    public Try<TLAuthzTokenClient> initialize(String jwtAuthzToken) {
        return validateAndDecodeToken(jwtAuthzToken)
                .flatMap(this::parseClaims)
                .onSuccess(claims -> authzClaims = claims)
                .map(x -> this);
    }

    /**
     * Returns the Network Node Id from the AuthZ token claims.
     *
     * @return the Network Node Id.
     */
    public String getNetworkNodeId() {
        return networkNodeId;
    }

    /**
     * The User Id from the AuthZ token claims.
     *
     * @return The user identifier.
     */
    public String getUserId() {
        return userId;
    }

    /**
     * The User Email from the AuthZ token claims.
     *
     * @return The user's email address.
     */
    public String getUserEmail() {
        return userEmail;
    }

    /**
     * Get the entirety of the AuthZ token claims.
     *
     * @return AuthZ claims
     */
    public JsonObject getAuthzClaims() {
        return authzClaims;
    }

    private Try<JsonObject> validateAndDecodeToken(String jwtAuthzToken) {
        return cachedKeyFactory.getPublicKey()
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

    private Try<JsonObject> validateAndDecodeToken(String jwtAuthzToken, PublicKey publicKey) {
        // NOTE: Required to handle cases where we do not have a AuthZ token.
        // OPA will attempt to use this empty Json Object and should reject any user activity.
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return Try.success(new JsonObject());
        }

        return Try.ofNullable(publicKey)
                .mapTry(pk -> Jwts.parser().setSigningKey(pk).parseClaimsJws(jwtAuthzToken).getBody())
                .mapException(this::mapDecodeExceptions)
                .flatMapTry(JsonObject::mapFrom);
    }

    private Try<JsonObject> validateAndDecodeTokenRetry(String jwtAuthzToken) {
        return refreshKeyFactory.getPublicKey()
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken, pk));
    }

    private Try<JsonObject> parseClaims(JsonObject authzToken) {
        return Try.ofNullable(authzToken)
                .mapTry(token -> {
                    // NOTE: USER claim is optional
                    if (authzToken.containsKey(USER)) {
                        JsonObject user = authzToken.getJsonObject(USER);

                        // NOTE: USER_ID claim is optional
                        userId = StringUtils.defaultString(user.getString(USER_ID));

                        // NOTE: USER_EMAIL claim is optional
                        userEmail = StringUtils.defaultString(user.getString(USER_EMAIL));

                        // NOTE: A User may not be associated with any COMPANIES. The claim is optional
                        if (authzToken.containsKey(COMPANIES)) {
                            JsonArray companiesInfo = authzToken.getJsonArray(COMPANIES);

                            // NOTE: A user should never be associated with more than one company.
                            if (companiesInfo != null && companiesInfo.size() > 1) {
                                defaultLogger.error("Authz Token contains more than one company information. "
                                        + "User id: " + userId);
                                throw new InternalServerErrorException(
                                        "Authz Token contains more than one company information");
                            }

                            // NOTE: If a user has no companies, it does not have a networkNodeId
                            if (companiesInfo == null || companiesInfo.size() == 0) {
                                networkNodeId = StringUtils.EMPTY;
                            } else {
                                networkNodeId = StringUtils.defaultString(companiesInfo.getJsonObject(0)
                                        .getString(NETWORK_NODE_ID));
                            }
                        }
                    }

                    return token;
                });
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
