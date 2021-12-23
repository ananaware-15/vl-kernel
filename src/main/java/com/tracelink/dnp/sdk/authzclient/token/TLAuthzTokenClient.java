package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.vault.PublicKeyFactory;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonArray;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.UnsupportedJwtException;
import io.jsonwebtoken.security.SignatureException;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.security.PublicKey;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.stream.Collectors;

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
    static final String LOCALE = "locale";
    static final String LANGUAGE = "language";
    static final String USER_EMAIL = "email";
    static final String MEMBERSHIPS = "Memberships";
    static final String MEMBERSHIP_NETWORK_NODE_ID = "networkNodeId";
    static final String MEMBERSHIP_APP_OWNER = "applicationOwner";
    static final String MEMBERSHIP_APP_NAME = "applicationName";
    static final String MEMBERSHIP_ACTIVE = "active";
    static final String TOKEN_V2_NETWORK_NODE_ID = "networkNodeId";
    static final String TOKEN_V2_COMPANY_MEMBERSHIPS = "CompanyMemberships";
    static final String TOKEN_V2_APP_MEMBERSHIPS = "ApplicationMemberships";
    static final String TOKEN_V2_APP_OWNER_NETWORK_NODE_ID = "applicationOwnerNetworkNodeId";
    static final String TOKEN_V2_PROCESS_NETWORK_MEMBERSHIPS = "ProcessNetworkMemberships";
    static final String TOKEN_V2_PROCESS_NETWORK_ID = "processNetworkId";

    private final ContextLogger defaultLogger;
    private final PublicKeyFactory cachedKeyFactory;
    private final PublicKeyFactory refreshKeyFactory;
    private String userId = StringUtils.EMPTY;
    private String locale = "default";
    private String language = "default";
    private String userEmail = StringUtils.EMPTY;
    private String networkNodeId = StringUtils.EMPTY;
    // map for app owner and app name to network node id set
    private Map<Pair<String, String>, Set<String>> appOwnerAppNameNetworkNodeIdsMap = new ConcurrentHashMap<>();
    private Map<String, Set<String>> processNetworkIdNetworkNodeIdsMap = new ConcurrentHashMap<>();
    private JsonObject authzClaims = new JsonObject();
    private List<CompanyMembership> companyMemberships = new ArrayList<>();
    private List<ApplicationMembership> applicationMemberships = new ArrayList<>();
    private List<ProcessNetworkMembership> processNetworkMemberships = new ArrayList<>();
    private VaultKeyLoader vaultKeyLoader;

    /**
     * Construct TLAuthzTokenClient.
     *
     * @param cachedKeyFactory  - Public key factory that supplies a cached key
     * @param refreshKeyFactory - Public key factory that supplies a refreshed key
     * @param vaultKeyLoader    - the vault key loader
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
     * @param appName application name
     * @return Network node id set for the app owner.
     */
    public Set<String> getMembershipNetworkNodeId(String appOwnerId, String appName) {
        return appOwnerAppNameNetworkNodeIdsMap.getOrDefault(Pair.of(appOwnerId, appName), new HashSet<>());
    }

    /**
     * Get network node id set by processNetworkId from the Authz token claims.
     *
     * @param processNetworkId processNetworkId
     * @return Network node id set for the processNetworkId.
     */
    public Set<String> getProcessNetworkMembershipNetworkNodeIds(String processNetworkId) {
        return processNetworkIdNetworkNodeIdsMap.getOrDefault(processNetworkId, new HashSet<>());
    }

    /**
     * Get the list of Company Memberships from the Authz token claims.
     *
     * @return The list of Company Memberships.
     */
    public List<CompanyMembership> getCompanyMemberships() {
        return companyMemberships;
    }

    /**
     * Get the list of Application Memberships from the Authz token claims.
     *
     * @return The list of Application Memberships.
     */
    public List<ApplicationMembership> getApplicationMemberships() {
        return applicationMemberships;
    }

    /**
     * Get the list of Process Network Memberships from the Authz token claims.
     *
     * @return The list of Process Network Memberships.
     */
    public List<ProcessNetworkMembership> getProcessNetworkMemberships() {
        return processNetworkMemberships;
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
                .flatMap(this::parseAppMembershipInfo)
                .flatMap(this::parseProcessNetworkMembershipsInfo)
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

                        // NOTE: Locale claim is optional
                        locale = StringUtils.defaultString(user.getString(LOCALE));

                        // NOTE: Language claim is optional
                        language = StringUtils.defaultString(user.getString(LANGUAGE));

                        // NOTE: USER_EMAIL claim is optional
                        userEmail = StringUtils.defaultString(user.getString(USER_EMAIL));

                        // NOTE: A User may not be associated with any COMPANIES. The claim is optional
                        if (authzToken.containsKey(COMPANIES)) {
                            // NOTE: Authz Token V1
                            JsonArray companiesInfo = authzToken.getJsonArray(COMPANIES);

                            // NOTE: A user should never be associated with more than one company.
                            if (companiesInfo != null && companiesInfo.size() > 1) {
                                defaultLogger.warn("Authz Token contains more than one company information. "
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
                        } else if (authzToken.containsKey(TOKEN_V2_COMPANY_MEMBERSHIPS)) {
                            // NOTE: TLNK-25135: Authz Token V2
                            JsonArray companyMembershipsInfo = authzToken.getJsonArray(
                                    TOKEN_V2_COMPANY_MEMBERSHIPS);

                            // Store deserialized CompanyMemberships to expose via context
                            companyMemberships = companyMembershipsInfo
                                    .stream()
                                    .map(membership -> Json.convertValue(membership,
                                            com.tracelink.dnp.pojos.authorization.tokenv2
                                                    .CompanyMembership.class)
                                            .getOrElseGet(ex -> {
                                                defaultLogger.error(
                                                        "Failed to deserialize CompanyMembership {}", membership);
                                                return new com.tracelink.dnp.pojos.authorization.tokenv2
                                                        .CompanyMembership();
                                            })
                                    )
                                    .map(CompanyMembershipImpl::from)
                                    .collect(Collectors.toList());

                            // NOTE: A user should never be associated with more than one company.
                            if (companyMembershipsInfo != null && companyMembershipsInfo.size() > 1) {
                                defaultLogger.error("Authz Token contains more than one company information. "
                                        + "User id: " + userId);
                                throw new InternalServerErrorException(
                                        "Authz Token contains more than one company information");
                            }

                            // NOTE: If a user has no companies, it does not have a networkNodeId
                            if (companyMembershipsInfo == null || companyMembershipsInfo.size() == 0) {
                                networkNodeId = StringUtils.EMPTY;
                            } else {
                                networkNodeId = StringUtils.defaultString(companyMembershipsInfo.getJsonObject(0)
                                        .getString(TOKEN_V2_NETWORK_NODE_ID));
                            }
                        }
                    }
                    return token;
                });
    }

    private Try<JsonObject> parseAppMembershipInfo(JsonObject authzToken) {
        return Try.ofNullable(authzToken)
                .mapTry(token -> {
                    if (authzToken.containsKey(MEMBERSHIPS)) {
                        // NOTE: Authz Token V1
                        JsonArray memberships = authzToken.getJsonArray(MEMBERSHIPS);
                        memberships.forEach(
                                membership -> {
                                    JsonObject membershipObj = (JsonObject) membership;
                                    if (membershipObj.getBoolean(MEMBERSHIP_ACTIVE, false)) {
                                        String appOwnerId = membershipObj.getString(MEMBERSHIP_APP_OWNER, null);
                                        String appName = membershipObj.getString(MEMBERSHIP_APP_NAME, null);
                                        String partnerNetworkNodeId
                                                = membershipObj.getString(MEMBERSHIP_NETWORK_NODE_ID, null);
                                        if (appOwnerId != null && appName != null && partnerNetworkNodeId != null) {
                                            Set<String> nwkNodeIdSet = appOwnerAppNameNetworkNodeIdsMap.computeIfAbsent(
                                                    Pair.of(appOwnerId, appName), key -> Sets.newHashSet());
                                            nwkNodeIdSet.add(partnerNetworkNodeId);
                                        }
                                    }
                                }
                        );
                    } else if (authzToken.containsKey(TOKEN_V2_APP_MEMBERSHIPS)) {
                        // NOTE: TLNK-25135: Authz Token V2
                        JsonArray appMemberships = authzToken.getJsonArray(TOKEN_V2_APP_MEMBERSHIPS);
                        applicationMemberships = appMemberships
                                .stream() // Store deserialized ApplicationMemberships to expose via context
                                .peek(membership -> {
                                    JsonObject membershipObj = (JsonObject) membership;
                                    String appOwnerId
                                            = membershipObj.getString(TOKEN_V2_APP_OWNER_NETWORK_NODE_ID, null);
                                    String appName = membershipObj.getString(MEMBERSHIP_APP_NAME, null);
                                    String partnerNetworkNodeId = membershipObj.getString(MEMBERSHIP_NETWORK_NODE_ID,
                                            null);
                                    if (appOwnerId != null && appName != null && partnerNetworkNodeId != null) {
                                        Set<String> nwkNodeIdSet = appOwnerAppNameNetworkNodeIdsMap.computeIfAbsent(
                                                Pair.of(appOwnerId, appName), key -> Sets.newHashSet());
                                        nwkNodeIdSet.add(partnerNetworkNodeId);
                                    }
                                })
                                .map(membership -> Json.convertValue(membership,
                                        com.tracelink.dnp.pojos.authorization.tokenv2.ApplicationMembership.class)
                                        .getOrElseGet(ex -> {
                                            defaultLogger.error(
                                                    "Failed to deserialize ApplicationMembership {}", membership);
                                            return new com.tracelink.dnp.pojos.authorization.tokenv2
                                                    .ApplicationMembership();
                                        }))
                                .map(ApplicationMembershipImpl::from)
                                .collect(Collectors.toList());
                    }
                    return token;
                });
    }

    private Try<JsonObject> parseProcessNetworkMembershipsInfo(JsonObject authzToken) {
        return Try.ofNullable(authzToken)
            .mapTry(token -> {
                if (authzToken.containsKey(TOKEN_V2_PROCESS_NETWORK_MEMBERSHIPS)) {
                    JsonArray processNetworkMemberships = authzToken.getJsonArray(TOKEN_V2_PROCESS_NETWORK_MEMBERSHIPS);
                    this.processNetworkMemberships = processNetworkMemberships
                            .stream()
                            .peek(membership -> {
                                JsonObject membershipObj = (JsonObject) membership;
                                String processNetworkId = membershipObj.getString(TOKEN_V2_PROCESS_NETWORK_ID, null);
                                String partnerNetworkNodeId = membershipObj.getString(MEMBERSHIP_NETWORK_NODE_ID, null);
                                if (processNetworkId != null && partnerNetworkNodeId != null) {
                                    Set<String> nwkNodeIdSet = processNetworkIdNetworkNodeIdsMap.computeIfAbsent(
                                            processNetworkId, key -> Sets.newHashSet());
                                    nwkNodeIdSet.add(partnerNetworkNodeId);
                                }
                            })
                            .map(membership -> Json.convertValue(membership,
                                    com.tracelink.dnp.pojos.authorization.tokenv2.ProcessNetworkMembership.class)
                                    .getOrElseGet(ex -> {
                                        defaultLogger.error(
                                                "Failed to deserialize ApplicationMembership {}", membership);
                                        return new com.tracelink.dnp.pojos.authorization.tokenv2
                                                .ProcessNetworkMembership();
                                    }))
                            .map(ProcessNetworkMembershipImpl::from)
                            .collect(Collectors.toList());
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

    public String getLocale() {
        return locale;
    }

    public void setLocale(String locale) {
        this.locale = locale;
    }

    public String getLanguage() {
        return language;
    }

    public void setLanguage(String language) {
        this.language = language;
    }
}
