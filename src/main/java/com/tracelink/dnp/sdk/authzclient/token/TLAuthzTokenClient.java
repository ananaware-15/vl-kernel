package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.vault.PublicKeyFactory;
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
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.security.PublicKey;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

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
    static final String MEMBERSHIPS = "Memberships";
    static final String MEMBERSHIP_NETWORK_NODE_ID = "networkNodeId";
    static final String MEMBERSHIP_APP_OWNER = "applicationOwner";
    static final String MEMBERSHIP_ACTIVE = "active";

    private final ContextLogger defaultLogger;
    private final PublicKeyFactory cachedKeyFactory;
    private final PublicKeyFactory refreshKeyFactory;
    private String userId = StringUtils.EMPTY;
    private String userEmail = StringUtils.EMPTY;
    private String networkNodeId = StringUtils.EMPTY;
    private Set<String> partnerIds = new HashSet<>();
    private Set<String> ownerIds = new HashSet<>();
    // map for app owner to network node id set
    private Map<String, Set<String>> membershipMap = new ConcurrentHashMap<>();
    private JsonObject authzClaims = new JsonObject();
    private VaultKeyLoader vaultKeyLoader;

    /**
     * Construct TLAuthzTokenClient.
     *
     * @param cachedKeyFactory  - Public key factory that supplies a cached key
     * @param refreshKeyFactory - Public key factory that supplies a refreshed key
     * @param vaultKeyLoader - the vault key loader
     * @param logger            - The context logger
     */
    public TLAuthzTokenClient(PublicKeyFactory cachedKeyFactory,
                              PublicKeyFactory refreshKeyFactory,
                              VaultKeyLoader vaultKeyLoader,
                              ContextLogger logger) {
        this.cachedKeyFactory = cachedKeyFactory;
        this.refreshKeyFactory = refreshKeyFactory;
        this.defaultLogger = logger;
        this.vaultKeyLoader = vaultKeyLoader;
    }

    /**
     * Initialize the TLAuthzTokenClient.
     *
     * @param jwtAuthzToken - AuthZ token from incoming request
     * @return This client, for chaining
     */
    public Single<TLAuthzTokenClient> initialize(String jwtAuthzToken) {
        return validateAndDecodeToken(jwtAuthzToken)
                .flatMap(this::parseClaims)
                .doOnSuccess(claims -> authzClaims = claims)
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
     * Get network node id set by app owner from the Authz token claims.
     *
     * @param appOwnerId application owner id
     * @return Network node id set for the app owner.
     */
    public Set<String> getMembershipNetworkNodeId(String appOwnerId) {
        return Try.ofNullable(appOwnerId)
                .map(membershipMap::get)
                .filter(Objects::nonNull)
                .orElse(Sets.newHashSet());
    }

    /**
     * Get partner ids from AuthZ token membership.
     *
     * @return list of partner ids
     */
    public Set<String> getPartnerIds() {
        return partnerIds;
    }

    /**
     * Get application owner ids from AuthZ token membership
     *
     * @return list of app owner ids.
     */
    public Set<String> getOwnerIds() {
        return ownerIds;
    }

    /**
     * Get the entirety of the AuthZ token claims.
     *
     * @return AuthZ claims
     */
    public JsonObject getAuthzClaims() {
        return authzClaims;
    }

    private Single<JsonObject> validateAndDecodeToken(String jwtAuthzToken) {
        // NOTE: Required to handle cases where we do not have a AuthZ token.
        // OPA will attempt to use this empty Json Object and should reject any user activity.
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return Single.just(new JsonObject());
        }

        return cachedKeyFactory.getPublicKey(vaultKeyLoader)
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken, pk))
                .onErrorResumeNext(ex -> {
                    defaultLogger.error("Failed to validate and decode token", ex);
                    if (ex instanceof InternalKeyMismatchException) {
                        return validateAndDecodeTokenRetry(jwtAuthzToken);
                    } else {
                        return Single.error(ex);
                    }
                });
    }

    private Single<JsonObject> validateAndDecodeToken(String jwtAuthzToken, PublicKey publicKey) {
        return Try.ofNullable(publicKey)
                    .mapTry(pk -> Jwts.parser().setSigningKey(pk).parseClaimsJws(jwtAuthzToken).getBody())
                    .mapException(this::mapDecodeExceptions)
                    .flatMapTry(JsonObject::mapFrom)
                    .toSingle();
    }

    private Single<JsonObject> validateAndDecodeTokenRetry(String jwtAuthzToken) {
        return refreshKeyFactory.getPublicKey(vaultKeyLoader)
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken, pk));
    }

    private Single<JsonObject> parseClaims(JsonObject authzToken) {
        return Try.ofNullable(authzToken)
                .flatMap(this::parseUserInfo)
                .flatMap(this::parseMembershipInfo)
                .toSingle();
    }

    private Try<JsonObject> parseUserInfo(JsonObject authzToken) {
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

    private Try<JsonObject> parseMembershipInfo(JsonObject authzToken) {
        return Try.ofNullable(authzToken)
                .mapTry(token -> {
                    if (authzToken.containsKey(MEMBERSHIPS)) {
                        JsonArray memberships = authzToken.getJsonArray(MEMBERSHIPS);
                        memberships.forEach(
                                membership -> {
                                    JsonObject membershipObj = (JsonObject) membership;
                                    if (membershipObj.containsKey(MEMBERSHIP_ACTIVE)) {
                                        if (membershipObj.getBoolean(MEMBERSHIP_ACTIVE)) {
                                            String appOwnerId = null;
                                            if (membershipObj.containsKey(MEMBERSHIP_APP_OWNER)) {
                                                appOwnerId = membershipObj.getString(MEMBERSHIP_APP_OWNER);
                                                ownerIds.add(appOwnerId);
                                            }

                                            if (membershipObj.containsKey(MEMBERSHIP_NETWORK_NODE_ID)) {
                                                String partnerId = membershipObj.getString(MEMBERSHIP_NETWORK_NODE_ID);
                                                partnerIds.add(partnerId);

                                                if (appOwnerId != null) {
                                                    Set<String> nwkNodeIdSet = membershipMap.computeIfAbsent(appOwnerId,
                                                            key -> Sets.newHashSet());
                                                    nwkNodeIdSet.add(partnerId);
                                                }
                                            }
                                        }
                                    }
                                }
                        );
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
