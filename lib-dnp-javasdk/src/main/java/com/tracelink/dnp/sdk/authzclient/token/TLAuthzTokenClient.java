package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.cache.Cache;
import com.google.common.cache.CacheBuilder;
import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.authorization.TokenV2ToV4Translator;
import com.tracelink.dnp.adminutils.authorization.exception.TokenValidationException;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.authorization.tokenv2.AuthorizationTokenV2;
import com.tracelink.dnp.pojos.authorization.tokenv4.Roles;
import com.tracelink.dnp.pojos.authorization.tokenv4.User;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.MalformedJwtException;
import io.jsonwebtoken.UnsupportedJwtException;
import io.jsonwebtoken.impl.DefaultClaims;
import io.jsonwebtoken.security.SignatureException;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.authzclient.AuthzConstants.TokenClaimKeyName.USER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_AUTHZ_TOKEN;

/**
 * The Authorization Token Client.
 */
public class TLAuthzTokenClient {
    static final String COMPANY_ID = "id";
    static final String COMPANY_NAME = "name";
    static final String COMPANY_ACTIVE = "active";
    static final String USER_ID = "id";
    static final String USER_EMAIL = "email";
    static final String MEMBERSHIP_NETWORK_NODE_ID = "networkNodeId";
    static final String MEMBERSHIP_APP_NAME = "applicationName";
    static final String MEMBERSHIP_ACTIVE = "active";
    static final String NETWORK_NODE_ID = "networkNodeId";
    static final String COMPANY_MEMBERSHIPS = "CompanyMemberships";
    static final String APP_MEMBERSHIPS = "ApplicationMemberships";
    static final String APP_OWNER_NETWORK_NODE_ID = "applicationOwnerNetworkNodeId";
    static final String PROCESS_NETWORK_MEMBERSHIPS = "ProcessNetworkMemberships";
    static final String PROCESS_NETWORK_ID = "processNetworkId";
    static final String ROLES = "Roles";
    private static final Cache<String, Claims> TOKEN_CLAIMS_CACHE = CacheBuilder.newBuilder()
            .maximumSize(200)
            .expireAfterWrite(18, TimeUnit.MINUTES)
            .build();

    private final ContextLogger defaultLogger;
    private String userId = StringUtils.EMPTY;
    private String agentId = StringUtils.EMPTY;
    private String locale = "en-US";
    private String language = "en-US";
    private String timeZone = "UTC";
    private String userEmail = StringUtils.EMPTY;
    private String onBehalfOfUserEmail = StringUtils.EMPTY;
    private String networkNodeId = StringUtils.EMPTY;
    // map for app owner and app name to network node id set
    private final Map<Pair<String, String>, Set<String>> appOwnerAppNameNetworkNodeIdsMap = new ConcurrentHashMap<>();
    private final Map<String, Set<String>> processNetworkIdNetworkNodeIdsMap = new ConcurrentHashMap<>();
    private Claims authzClaims = new DefaultClaims();
    private List<CompanyMembership> companyMemberships = new ArrayList<>();
    private List<ApplicationMembership> applicationMemberships = new ArrayList<>();
    private List<ProcessNetworkMembership> processNetworkMemberships = new ArrayList<>();
    private final VaultKeyLoader vaultKeyLoader;
    private final AtomicBoolean keyMismatchRetried = new AtomicBoolean();
    private final DnpContextBuilder builder;
    private AuthzTokenRefresher authzTokenRefresher;

    /**
     * Construct TLAuthzTokenClient.
     *
     * @param contextBuilder - the contextBuilder
     */
    public TLAuthzTokenClient(DnpContextBuilder contextBuilder) {
        this.builder = contextBuilder;
        this.defaultLogger = contextBuilder.getLogger().createChildLogger(TLAuthzTokenClient.class.getName());
        this.vaultKeyLoader = contextBuilder.getVaultKeyLoader();
    }

    /**
     * Initialize the TLAuthzTokenClient.
     *
     * @param jwtAuthzToken - AuthZ token from incoming request
     * @return This client, for chaining
     */
    public Single<TLAuthzTokenClient> initialize(String jwtAuthzToken) {
        return Single.just(jwtAuthzToken)
                .flatMap(this::validateAndDecodeToken)
                .flatMap(this::parseClaims)
                .doOnSuccess(claims -> authzClaims = claims)
                .map(x -> this);
    }


    /**
     * This method is intended for testing purposes.
     *
     * @return a view of the cache.
     */
    static Map<String, Claims> getCacheView() {
        return TOKEN_CLAIMS_CACHE.asMap();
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
     * Return the current user's locale.
     *
     * @return User locale
     */
    public String getLocale() {
        return locale;
    }

    /**
     * Return the current user's language.
     *
     * @return User language
     */
    public String getLanguage() {
        return language;
    }

    /**
     * Return the current user's time zone.
     *
     * @return User time zone
     */
    public String getTimeZone() {
        return timeZone;
    }

    /**
     * Return the agentId
     *
     * @return the agentId
     */
    public String getAgentId() {
        return agentId;
    }

    /**
     * Return the onBehalfOfUserEmail
     *
     * @return the onBehalfOfUserEmail
     */
    public String getOnBehalfOfUserEmail() {
        return onBehalfOfUserEmail;
    }

    /**
     * Get network node id set by app owner from the Authz token claims.
     *
     * @param appOwnerId application owner id
     * @param appName    application name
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
    public Claims getAuthzClaims() {
        return authzClaims;
    }

    private Single<Claims> validateAndDecodeToken(String jwtAuthzToken) {
        // NOTE: Required to handle cases where we do not have a AuthZ token.
        // OPA will attempt to use this empty Json Object and should reject any user activity.
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase(DEFAULT_AUTHZ_TOKEN)) {
            return Single.just(new DefaultClaims());
        }

        return getTokenClaimsFromCacheOrParseTokenAndUpdateCache(jwtAuthzToken)
                .onErrorResumeNext(ex -> {
                    defaultLogger.error("Failed to validate and decode token", ex);
                    if (TokenValidationException.matchReason(ex, TokenValidationException.Reason.PUBLIC_KEY_MISMATCH)
                            && keyMismatchRetried.compareAndSet(false, true)) {
                        return validateAndDecodeTokenRetry(jwtAuthzToken)
                                .doOnSuccess(ign -> keyMismatchRetried.set(false));
                    } else {
                        return Single.error(ex);
                    }
                });
    }

    private Single<Claims> getTokenClaimsFromCacheOrParseTokenAndUpdateCache(String jwtAuthzToken) {
        return Single.just(jwtAuthzToken)
                .map(tok -> MutablePair.of(StringUtils.substringAfterLast(tok, "."), tok))
                .flatMap(hashAndToken -> {
                    if (StringUtils.isNotEmpty(hashAndToken.getLeft())) {
                        var claimsFromCache = TOKEN_CLAIMS_CACHE.getIfPresent(hashAndToken.getLeft());
                        return MapUtils.isNotEmpty(claimsFromCache)
                                ? Single.just(claimsFromCache)
                                : parseToken(hashAndToken)
                                .flatMap(claims -> updateTokenClaimsCache(hashAndToken.getLeft(), claims));
                    } else {
                        return parseToken(MutablePair.of(StringUtils.EMPTY, jwtAuthzToken));
                    }
                });
    }

    private Single<Claims> updateTokenClaimsCache(String hash, Claims claims) {
        return Single.fromCallable(() -> {
            TOKEN_CLAIMS_CACHE.put(hash, claims);
            defaultLogger.debug(() -> "Added token cache entry. Cache size " + TOKEN_CLAIMS_CACHE.size());
            return claims;
        });
    }

    private Single<Claims> parseToken(MutablePair<String, String> hashAndToken) {
        return tokenToClaims(hashAndToken.getRight())
                .onErrorResumeNext(throwable -> refreshToken(throwable, hashAndToken))
                .onErrorResumeNext(throwable -> attemptParsingTokenV2(throwable, hashAndToken.getRight()))
                .onErrorResumeNext(throwable -> Single.error(this.mapDecodeExceptions(throwable)));
    }

    private Single<Claims> tokenToClaims(String jwtAuthzToken) {
        return vaultKeyLoader.getTokenParser()
                .map(parser -> parser.parseClaimsJws(jwtAuthzToken).getBody());
    }

    private Single<Claims> refreshToken(Throwable originalThrowable, MutablePair<String, String> hashAndToken) {
        if (originalThrowable instanceof ExpiredJwtException) {
            if (this.authzTokenRefresher == null) {
                this.authzTokenRefresher = new AuthzTokenRefresher(this.builder);
            }
            defaultLogger.info("Detected expired token. Attempting to refresh the token");
            return this.authzTokenRefresher.refreshToken(hashAndToken.getRight())
                    .onErrorResumeNext(error -> {
                        defaultLogger.error("Attempts to refresh the token failed with cause: " + error.getMessage());
                        return Single.error(originalThrowable);
                    })
                    .doOnSuccess(refreshedToken -> {
                        hashAndToken.setLeft(StringUtils.substringAfterLast(refreshedToken, "."));
                        hashAndToken.setRight(refreshedToken);
                        //updating the token header with the refreshed token for further request processing.
                        if (Objects.nonNull(this.builder.getHeader().getContext())) {
                            this.builder.getHeader().getContext().setAuthzToken(refreshedToken);
                        }
                    })
                    .flatMap(this::tokenToClaims)
                    .doOnSuccess(tokenClaims ->
                            defaultLogger.info(() -> "Successfully refreshed the token for subject: "
                                    + tokenClaims.getSubject()));
        }
        return Single.error(originalThrowable);
    }

    //for testing purposes
    void setTestTokenRefresher(AuthzTokenRefresher refresher) {
        this.authzTokenRefresher = refresher;
    }

    //TODO remove when all tokens from queued messages will be in the v4 format
    private Single<Claims> attemptParsingTokenV2(Throwable throwable, String jwtAuthzToken) {
        if (throwable instanceof MalformedJwtException) {
            defaultLogger.debug("Detected Authz token with v2 format. Attempting to translate it to v4");
            var startTime = System.currentTimeMillis();
            return vaultKeyLoader.getTokenParserV2()
                    .map(parser -> parser.parseClaimsJws(jwtAuthzToken).getBody())
                    .flatMap(originalClaims -> Json.convertValue(originalClaims, AuthorizationTokenV2.class)
                            .map(TokenV2ToV4Translator::new)
                            .flatMap(TokenV2ToV4Translator::translate)
                            .map(tokenV4 -> {
                                Claims claims = Jwts.claims();
                                claims.put(USER, tokenV4.getUser());
                                claims.put(COMPANY_MEMBERSHIPS, tokenV4.getCompanyMemberships().toArray(
                                        new com.tracelink.dnp.pojos.authorization.tokenv4.CompanyMembership[0]));
                                claims.put(APP_MEMBERSHIPS, tokenV4.getApplicationMemberships().toArray(
                                        new com.tracelink.dnp.pojos.authorization.tokenv4.ApplicationMembership[0]));
                                claims.put(PROCESS_NETWORK_MEMBERSHIPS, tokenV4.getProcessNetworkMemberships().toArray(
                                        new com.tracelink.dnp.pojos.authorization.tokenv4.ProcessNetworkMembership[0]));
                                claims.put(ROLES, tokenV4.getRoles());
                                return claims;
                            })
                            .onSuccess(ign ->
                                    defaultLogger.trace("Successfully translated Authz token from v2 to v4 in {} ms",
                                            System.currentTimeMillis() - startTime))
                            .onFailure(exception ->
                                    defaultLogger.error("Failed to translate Authz token from v2 to v4", exception))
                            .toSingle());
        }
        return Single.error(throwable);
    }

    private Single<Claims> validateAndDecodeTokenRetry(String jwtAuthzToken) {
        return vaultKeyLoader.reload()
                .flatMap(pk -> validateAndDecodeToken(jwtAuthzToken));
    }

    private Single<Claims> parseClaims(Claims authzToken) {
        return Try.ofNullable(authzToken)
                .flatMap(this::parseUserInfo)
                .flatMap(this::parseAppMembershipInfo)
                .flatMap(this::parseProcessNetworkMembershipsInfo)
                .toSingle();
    }

    private Try<Claims> parseUserInfo(Claims authzToken) {
        return Try.success(authzToken)
                .mapTry(token -> {
                    // NOTE: USER claim is optional
                    if (authzToken.containsKey(USER)) {
                        User user = authzToken.get(USER, User.class);

                        // NOTE: USER_ID claim is optional
                        userId = StringUtils.defaultString(user.getId());

                        // NOTE: agent_ID claim is optional
                        agentId = StringUtils.defaultString(user.getAgentId());

                        // NOTE: Locale claim is optional
                        locale = StringUtils.defaultString(user.getLocale());

                        // NOTE: Language claim is optional
                        language = StringUtils.defaultString(user.getLanguage());

                        // NOTE: TimeZone claim is optional
                        timeZone = StringUtils.defaultString(user.getTimezone());

                        // NOTE: USER_EMAIL claim is optional
                        userEmail = StringUtils.defaultString(user.getEmail());

                        // NOTE: USER_EMAIL claim is optional
                        onBehalfOfUserEmail = StringUtils.defaultString(user.getOnBehalfOfUserEmail());

                        // NOTE: A User may not be associated with any COMPANIES. The claim is optional
                        if (authzToken.containsKey(COMPANY_MEMBERSHIPS)) {
                            // NOTE: TLNK-25135: Authz Token V2
                            var companyMembershipsInfo = authzToken.get(
                                    COMPANY_MEMBERSHIPS, com.tracelink.dnp.pojos.authorization.tokenv4
                                            .CompanyMembership[].class);

                            // Store deserialized CompanyMemberships to expose via context
                            companyMemberships = Arrays.stream(companyMembershipsInfo)
                                    .map(CompanyMembershipImpl::from)
                                    .collect(Collectors.toList());

                            // NOTE: A user should never be associated with more than one company.
                            if (companyMemberships.size() > 1) {
                                defaultLogger.error("Authz Token contains more than one company information. "
                                        + "User id: " + userId);
                                throw new InternalServerErrorException(
                                        "Authz Token contains more than one company information");
                            }

                            // NOTE: If a user has no companies, it does not have a networkNodeId
                            networkNodeId = CollectionUtils.isEmpty(companyMemberships)
                                    ? StringUtils.EMPTY
                                    : StringUtils.defaultString(companyMemberships.get(0).networkNodeId());
                        }
                    }
                    return token;
                });
    }

    private Try<Claims> parseAppMembershipInfo(Claims authzToken) {
        return Try.success(authzToken)
                .mapTry(token -> {
                    if (authzToken.containsKey(APP_MEMBERSHIPS)) {
                        var appMemberships = authzToken.get(APP_MEMBERSHIPS,
                                com.tracelink.dnp.pojos.authorization.tokenv4.ApplicationMembership[].class);

                        var roles = authzToken.get("Roles", Roles.class);

                        applicationMemberships = Arrays.stream(appMemberships)
                                .peek(this::extractMembership)
                                .map(mb -> ApplicationMembershipImpl.from(mb, roles))
                                .collect(Collectors.toList());
                    }
                    return token;
                });
    }

    private void extractMembership(com.tracelink.dnp.pojos.authorization.tokenv4.ApplicationMembership membership) {
        String appOwnerId = membership.getApplicationOwnerNetworkNodeId();
        String appName = membership.getApplicationName();
        String partnerNetworkNodeId = membership.getNetworkNodeId();
        if (appOwnerId != null && appName != null && partnerNetworkNodeId != null) {
            Set<String> nwkNodeIdSet = appOwnerAppNameNetworkNodeIdsMap.computeIfAbsent(
                    Pair.of(appOwnerId, appName), key -> Sets.newHashSet());
            nwkNodeIdSet.add(partnerNetworkNodeId);
        }
    }

    private Try<Claims> parseProcessNetworkMembershipsInfo(Claims authzToken) {
        return Try.success(authzToken)
                .mapTry(token -> {
                    if (authzToken.containsKey(PROCESS_NETWORK_MEMBERSHIPS)) {
                        var processNetworkMemberships = authzToken.get(
                                PROCESS_NETWORK_MEMBERSHIPS,
                                com.tracelink.dnp.pojos.authorization.tokenv4.ProcessNetworkMembership[].class);
                        var roles = authzToken.get("Roles", Roles.class);
                        this.processNetworkMemberships = Arrays.stream(processNetworkMemberships)
                                .peek(this::extractProcessNetworkMembership)
                                .map(mb -> ProcessNetworkMembershipImpl.from(mb, roles))
                                .collect(Collectors.toList());
                    }
                    return token;
                });
    }

    private void extractProcessNetworkMembership(com.tracelink.dnp.pojos.authorization
                                                         .tokenv4.ProcessNetworkMembership membership) {
        String processNetworkId = membership.getProcessNetworkId();
        String partnerNetworkNodeId = membership.getNetworkNodeId();
        if (processNetworkId != null && partnerNetworkNodeId != null) {
            Set<String> nwkNodeIdSet = processNetworkIdNetworkNodeIdsMap.computeIfAbsent(
                    processNetworkId, key -> Sets.newHashSet());
            nwkNodeIdSet.add(partnerNetworkNodeId);
        }
    }

    private Throwable mapDecodeExceptions(Throwable throwable) {
        if (throwable instanceof ExpiredJwtException) {
            return new TokenValidationException(
                    TokenValidationException.Reason.AUTHORIZATION_TOKEN_EXPIRED, throwable);
        } else if (throwable instanceof SignatureException || throwable instanceof UnsupportedJwtException) {
            return new TokenValidationException(
                    TokenValidationException.Reason.PUBLIC_KEY_MISMATCH, throwable);
        } else if (throwable instanceof JwtException || throwable instanceof ClassCastException) {
            return new TokenValidationException(
                    TokenValidationException.Reason.INVALID_AUTHORIZATION_TOKEN_TYPE, throwable);
        } else {
            return throwable;
        }
    }
}
