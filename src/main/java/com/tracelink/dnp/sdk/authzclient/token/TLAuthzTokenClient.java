package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.authorization.tokenv3.User;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.context.headers.membership.ApplicationMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.CompanyMembershipImpl;
import com.tracelink.dnp.sdk.context.headers.membership.ProcessNetworkMembershipImpl;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.UnsupportedJwtException;
import io.jsonwebtoken.impl.DefaultClaims;
import io.jsonwebtoken.security.SignatureException;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;

/**
 * The Authorization Token Client.
 */
public class TLAuthzTokenClient {
    static final String COMPANY_ID = "id";
    static final String COMPANY_NAME = "name";
    static final String COMPANY_ACTIVE = "active";
    static final String USER = "User";
    static final String USER_ID = "id";
    static final String LOCALE = "locale";
    static final String LANGUAGE = "language";
    static final String USER_EMAIL = "email";
    static final String MEMBERSHIP_NETWORK_NODE_ID = "networkNodeId";
    static final String MEMBERSHIP_APP_NAME = "applicationName";
    static final String MEMBERSHIP_ACTIVE = "active";
    static final String TOKEN_V2_NETWORK_NODE_ID = "networkNodeId";
    static final String TOKEN_V2_COMPANY_MEMBERSHIPS = "CompanyMemberships";
    static final String TOKEN_V2_APP_MEMBERSHIPS = "ApplicationMemberships";
    static final String TOKEN_V2_APP_OWNER_NETWORK_NODE_ID = "applicationOwnerNetworkNodeId";
    static final String TOKEN_V2_PROCESS_NETWORK_MEMBERSHIPS = "ProcessNetworkMemberships";
    static final String TOKEN_V2_PROCESS_NETWORK_ID = "processNetworkId";

    private final ContextLogger defaultLogger;
    private String userId = StringUtils.EMPTY;
    private String locale = "en-US";
    private String language = "en-US";
    private String userEmail = StringUtils.EMPTY;
    private String networkNodeId = StringUtils.EMPTY;
    private User user = new User();
    // map for app owner and app name to network node id set
    private Map<Pair<String, String>, Set<String>> appOwnerAppNameNetworkNodeIdsMap = new ConcurrentHashMap<>();
    private Map<String, Set<String>> processNetworkIdNetworkNodeIdsMap = new ConcurrentHashMap<>();
    private Claims authzClaims = new DefaultClaims();
    private List<CompanyMembership> companyMemberships = new ArrayList<>();
    private List<ApplicationMembership> applicationMemberships = new ArrayList<>();
    private List<ProcessNetworkMembership> processNetworkMemberships = new ArrayList<>();
    private final VaultKeyLoader vaultKeyLoader;
    private final AtomicBoolean keyMismatchRetried = new AtomicBoolean();

    /**
     * Construct TLAuthzTokenClient.
     *
     * @param vaultKeyLoader - the vault key loader
     * @param logger         - The context logger
     */
    public TLAuthzTokenClient(VaultKeyLoader vaultKeyLoader, ContextLogger logger) {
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
     * The User object from the AuthZ token claims.
     *
     * @return The authz User claims record
     */
    public User getUser() {
        return user;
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
        if (StringUtils.isEmpty(jwtAuthzToken) || jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return Single.just(new DefaultClaims());
        }

        return parseToken(jwtAuthzToken)
                .onErrorResumeNext(ex -> {
                    defaultLogger.error("Failed to validate and decode token", ex);
                    if (ex instanceof InternalKeyMismatchException
                            && keyMismatchRetried.compareAndSet(false, true)) {
                        return validateAndDecodeTokenRetry(jwtAuthzToken)
                                .doOnSuccess(ign -> keyMismatchRetried.set(false));
                    } else {
                        return Single.error(ex);
                    }
                });
    }

    private Single<Claims> parseToken(String jwtAuthzToken) {
        return vaultKeyLoader.getTokenParser()
                .map(parser -> parser.parseClaimsJws(jwtAuthzToken).getBody())
                .onErrorResumeNext(throwable -> Single.error(this.mapDecodeExceptions(throwable)));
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
                        // Store a copy of the entire User record for use by lib-admin-util
                        this.user = Try.ofNullable(authzToken.get(USER))
                                .flatMapTry(user -> Json.convertValue(user, User.class))
                                .onFailure(ex ->
                                        defaultLogger.error("Error deserializing User portion of the token: ", ex))
                                .orElse((User) null);

                        Map<String, String> user = authzToken.get(USER, Map.class);

                        // NOTE: USER_ID claim is optional
                        userId = user.getOrDefault(USER_ID, StringUtils.EMPTY);

                        // NOTE: Locale claim is optional
                        locale = user.getOrDefault(LOCALE, StringUtils.EMPTY);

                        // NOTE: Language claim is optional
                        language = user.getOrDefault(LANGUAGE, StringUtils.EMPTY);

                        // NOTE: USER_EMAIL claim is optional
                        userEmail = user.getOrDefault(USER_EMAIL, StringUtils.EMPTY);

                        // NOTE: A User may not be associated with any COMPANIES. The claim is optional
                        if (authzToken.containsKey(TOKEN_V2_COMPANY_MEMBERSHIPS)) {
                            // NOTE: TLNK-25135: Authz Token V2
                            com.tracelink.dnp.pojos.authorization.tokenv2
                                    .CompanyMembership[] companyMembershipsInfo = authzToken.get(
                                    TOKEN_V2_COMPANY_MEMBERSHIPS, com.tracelink.dnp.pojos.authorization.tokenv2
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
                            if (companyMemberships.size() == 0) {
                                networkNodeId = StringUtils.EMPTY;
                            } else {
                                networkNodeId = StringUtils.defaultString(companyMemberships.get(0).networkNodeId());
                            }
                        }
                    }
                    return token;
                });
    }

    private Try<Claims> parseAppMembershipInfo(Claims authzToken) {
        return Try.success(authzToken)
                .mapTry(token -> {
                    if (authzToken.containsKey(TOKEN_V2_APP_MEMBERSHIPS)) {
                        var appMemberships = authzToken.get(TOKEN_V2_APP_MEMBERSHIPS,
                                com.tracelink.dnp.pojos.authorization.tokenv2.ApplicationMembership[].class);

                        applicationMemberships = Arrays.stream(appMemberships)
                                .peek(membership -> {
                                    String appOwnerId = membership.getApplicationOwnerNetworkNodeId();
                                    String appName = membership.getApplicationName();
                                    String partnerNetworkNodeId = membership.getNetworkNodeId();
                                    if (appOwnerId != null && appName != null && partnerNetworkNodeId != null) {
                                        Set<String> nwkNodeIdSet = appOwnerAppNameNetworkNodeIdsMap.computeIfAbsent(
                                                Pair.of(appOwnerId, appName), key -> Sets.newHashSet());
                                        nwkNodeIdSet.add(partnerNetworkNodeId);
                                    }
                                })
                                .map(ApplicationMembershipImpl::from)
                                .collect(Collectors.toList());
                    }
                    return token;
                });
    }

    private Try<Claims> parseProcessNetworkMembershipsInfo(Claims authzToken) {
        return Try.success(authzToken)
                .mapTry(token -> {
                    if (authzToken.containsKey(TOKEN_V2_PROCESS_NETWORK_MEMBERSHIPS)) {
                        var processNetworkMemberships = authzToken.get(
                                TOKEN_V2_PROCESS_NETWORK_MEMBERSHIPS,
                                com.tracelink.dnp.pojos.authorization.tokenv2.ProcessNetworkMembership[].class);
                        this.processNetworkMemberships = Arrays.stream(processNetworkMemberships)
                                .peek(membership -> {
                                    String processNetworkId = membership.getProcessNetworkId();
                                    String partnerNetworkNodeId = membership.getNetworkNodeId();
                                    if (processNetworkId != null && partnerNetworkNodeId != null) {
                                        Set<String> nwkNodeIdSet = processNetworkIdNetworkNodeIdsMap.computeIfAbsent(
                                                processNetworkId, key -> Sets.newHashSet());
                                        nwkNodeIdSet.add(partnerNetworkNodeId);
                                    }
                                })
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
