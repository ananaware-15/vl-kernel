package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.tracelink.dnp.adminutils.authorization.exception.TokenValidationException;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.headers.membership.accessrole.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.accessrole.Permission;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.util.TLCollection;
import com.tracelink.dnp.pojos.authorization.tokenv4.User;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.authzclient.AuthzConstants;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.DnpOpaInput;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.DnpFileUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import io.reactivex.Single;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.joda.time.DateTime;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.security.KeyPair;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.authzclient.AuthzConstants.TokenClaimKeyName.USER;
import static com.tracelink.dnp.sdk.authzclient.token.LocalAuthzTokenClientFactory.KEYS_AND_SIGNATURE;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_AUTHZ_TOKEN;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.powermock.api.mockito.PowerMockito.mock;
import static org.powermock.api.mockito.PowerMockito.when;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Jwts.class})
public class TLAuthzTokenClientTest {

    private static final String PROCESS_NETWORK_NAME = "processNetworkName";
    private static final String PROCESS_NETWORK_OWNER_NODE_ID = "processNetworkOwnerNetworkNodeId";
    private static final String SERVICE_ID = "serviceId";
    private static final String ROLES = "roles";
    private static final String PERMISSIONS = "permissions";
    private static final String DISPLAY_NAME = "displayName";
    private static final String PERMISSION_NAME = "permissionName";
    private static final String IS_ADMINISTRATION_ONLY = "isAdministrationOnly";
    private static final String PERMISSION_TYPE = "permissionType";
    private static final String PARTNER_NETWORK_NODE_IDS = "partnerNetworkNodeIds";

    private static final ContextLogger logger = UnitTestUtils.createUnitTestLogger(TLAuthzTokenClientTest.class);

    private static final KeyPair defaultKeyPair = KEYS_AND_SIGNATURE.getKey();

    public static TLAuthzTokenClient signEncodeAndGetTokenFromPath(String jsonStringTokenPath) {
        var jsonToken = DnpFileUtils.readFile(jsonStringTokenPath, TLAuthzTokenClientTest.class).get();
        return signEncodeAndGetToken(jsonToken);
    }

    public static TLAuthzTokenClient signEncodeAndGetToken(String jsonStringToken) {
        var tokenMap = Json.decodeValue(jsonStringToken, TypeReferences.MAP_STRING_OBJECT).get();
        return signEncodeAndGetToken(tokenMap);
    }

    public static TLAuthzTokenClient signEncodeAndGetToken(Map<String, ?> tokenMap) {
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .setClaims(tokenMap)
                .compact();

        TLAuthzTokenClient tknClient = createTokenClient();
        return tknClient.initialize(jwt)
                .doOnError(Throwable::printStackTrace)
                .test().values().get(0);
    }

    @Test
    public void testInitializeSuccessFull() {
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .compact();

        TLAuthzTokenClient tknClient = createTokenClient();
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                    assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                    assertThat(client.getNetworkNodeId(), is(company.get(TLAuthzTokenClient.NETWORK_NODE_ID)));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessEmptyToken() {
        testInitializeSuccessEmptyOrDefaultToken(StringUtils.EMPTY);
        testInitializeSuccessEmptyOrDefaultToken(DEFAULT_AUTHZ_TOKEN);
    }

    public void testInitializeSuccessEmptyOrDefaultToken(String jwt) {
        TLAuthzTokenClient tknClient = createTokenClient();
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(StringUtils.EMPTY));
                    assertThat(client.getUserEmail(), is(StringUtils.EMPTY));
                    assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessUserInfoOnly() {
        Map<String, Object> user = generateUser();
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .compact();

        TLAuthzTokenClient tknClient = createTokenClient();
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                    assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                    assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessUserIdOnly() {
        Map<String, Object> user = generateUser();
        user.remove(TLAuthzTokenClient.USER_EMAIL);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .compact();

        TLAuthzTokenClient tknClient = createTokenClient();
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                    assertThat(client.getUserEmail(), is(StringUtils.EMPTY));
                    assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);

    }

    @Test
    public void testInitializeSuccessUserEmailOnly() {
        Map<String, Object> user = generateUser();
        user.remove(TLAuthzTokenClient.USER_ID);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .compact();

        TLAuthzTokenClient tknClient = createTokenClient();
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(jwt);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(StringUtils.EMPTY));
                    assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                    assertThat(client.getNetworkNodeId(), is(StringUtils.EMPTY));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessRefreshExpiredToken() {
        Map<String, Object> user = generateUser();
        user.remove(TLAuthzTokenClient.USER_ID);

        String expiredJwt = Jwts.builder()
                .setExpiration(DateTime.now().minusHours(1).toDate())
                .setIssuedAt(DateTime.now().minusHours(2).toDate())
                .setSubject("testUserId")
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .compact();

        String refreshedJwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .setSubject("testUserId")
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .compact();

        var dataPair = createTokenClientAndGetContextBuilder(null);
        var contextBuilder = dataPair.getLeft();
        var client = dataPair.getRight();
        AuthzTokenRefresher refresher = mock(AuthzTokenRefresher.class);
        when(refresher.refreshToken(expiredJwt)).thenReturn(Single.just(refreshedJwt));
        client.setTestTokenRefresher(refresher);

        client.initialize(expiredJwt)
                .doOnSuccess(cl -> {
                    assertThat(cl.getUserId(), is(StringUtils.EMPTY));
                    assertThat(cl.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                    assertThat(cl.getNetworkNodeId(), is(StringUtils.EMPTY));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);

        assertEquals("The context builder expected to have the token refreshed but it is not",
                refreshedJwt, contextBuilder.getHeader().getContext().getAuthzToken());
    }

    @Test
    public void testInitializeFailMissingPublicKey() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        when(vaultKeyLoader.getTokenParser()).thenReturn(Single.error(new IllegalArgumentException("Expected")));
        TLAuthzTokenClient client = createTokenClient(vaultKeyLoader);

        Single<TLAuthzTokenClient> clientTry = client.initialize("token");
        clientTry
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(IllegalArgumentException.class)));
                })
                .test()
                .assertError(IllegalArgumentException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailInvalidToken() {
        Single<TLAuthzTokenClient> clientTry =
                createTokenClient()
                        .initialize("I'm an evil hacker. In a tea pot!");

        clientTry
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(AccessDeniedException.class)));
                })
                .test()
                .assertError(AccessDeniedException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailExpiredToken() {
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().minusHours(1).toDate())
                .setIssuedAt(DateTime.now().minusHours(2).toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .compact();

        var client = createTokenClient();
        AuthzTokenRefresher refresher = mock(AuthzTokenRefresher.class);
        when(refresher.refreshToken(jwt)).thenReturn(Single.error(new RuntimeException("temporary failure")));
        client.setTestTokenRefresher(refresher);

        client.initialize(jwt)
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(AccessDeniedException.class)));
                })
                .test()
                .assertError(AccessDeniedException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailTooManyCompanies() {
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, generateUser())
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(generateCompany(), generateCompany()))
                .compact();

        Single<TLAuthzTokenClient> clientTry = createTokenClient()
                .initialize(jwt);

        clientTry
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(InternalServerErrorException.class)));
                })
                .test()
                .assertError(InternalServerErrorException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailTooManyCompanyMemberships() {
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, generateUser())
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(generateCompany(), generateCompany()))
                .compact();

        Single<TLAuthzTokenClient> clientTry = createTokenClient()
                .initialize(jwt);

        clientTry
                .doOnError(err -> {
                    assertThat(err, is(instanceOf(InternalServerErrorException.class)));
                })
                .test()
                .assertError(InternalServerErrorException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeSuccessFailSignatureOnce() {
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .compact();

        Single<TLAuthzTokenClient> clientTry = createTokenClient()
                .initialize(jwt);

        clientTry
                .doOnSuccess(client -> {
                    assertThat(client.getUserId(), is(user.get(TLAuthzTokenClient.USER_ID)));
                    assertThat(client.getUserEmail(), is(user.get(TLAuthzTokenClient.USER_EMAIL)));
                    assertThat(client.getNetworkNodeId(), is(company.get(TLAuthzTokenClient.NETWORK_NODE_ID)));
                })
                .test()
                .assertNoErrors()
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailSignatureTwice() {
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(Keys.keyPairFor(SignatureAlgorithm.RS384).getPrivate(), SignatureAlgorithm.RS384)
                .compact();

        Single<TLAuthzTokenClient> clientTry = createTokenClient()
                .initialize(jwt);

        clientTry
                .doOnError(err -> TokenValidationException.matchReason(err, TokenValidationException.Reason.PUBLIC_KEY_MISMATCH))
                .test()
                .assertError(TokenValidationException.class)
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testMembership() {
        TLAuthzTokenClient.getCacheView().clear();
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();
        String app1 = uuid();
        String app2 = uuid();
        String networkNodeId1 = uuid();
        String networkNodeId2 = uuid();
        String appName1 = RandomStringUtils.randomAlphabetic(5);
        String appName2 = RandomStringUtils.randomAlphabetic(5);
        String serviceId = uuid();
        List<Map<String, Object>> roles1 = generateAccessRoles(networkNodeId1);
        List<Map<String, Object>> roles2 = generateAccessRoles(networkNodeId2);
        //Map<String, Object> m1 = generateAppMembership(app1, app1, appName1, serviceId, roles);
        // membership 1 - owner of app 1
        Map<String, Object> m1 = generateAppMembership(app1, networkNodeId1, appName1, serviceId, roles1);
        // membership 2 - partner of app 1
        Map<String, Object> m2 = generateAppMembership(app1, networkNodeId1, appName1, serviceId, roles2);
        // membership 3 - owner of app 2
        Map<String, Object> m3 = generateAppMembership(app2, networkNodeId2, appName2, serviceId, roles2);
        // membership 4 - partner 1 of app 2
        Map<String, Object> m4 = generateAppMembership(app2, networkNodeId1, appName2, serviceId, roles1);
        // membership 5 - partner 2 of app 2
        Map<String, Object> m5 = generateAppMembership(app2, networkNodeId2, appName2, serviceId, roles2);
        // membership 6 - inactive owner for app 2
        Map<String, Object> m6 = generateAppMembership(app2, app2, appName2, serviceId, roles2);

        // user 1 - owner of app 1, 2 partner of app 2
        String jwt1 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, List.of(m1, m4, m5))
                .compact();
        createTokenClient().initialize(jwt1)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(networkNodeId1))
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1, networkNodeId2))
                )
                .awaitDone(10, TimeUnit.SECONDS);

        // user 2 - partner of app 1, partner of app 2
        String jwt2 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, List.of(m2, m4, m5))
                .compact();
        createTokenClient().initialize(jwt2)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(networkNodeId1))
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1, networkNodeId2))
                )
                .awaitDone(10, TimeUnit.SECONDS);

        // user 3 - no membership for app 1, partner of app 2
        String jwt3 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, List.of(m4))
                .compact();
        createTokenClient().initialize(jwt3)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet())
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1))
                )
                .awaitDone(10, TimeUnit.SECONDS);

        // user 4 - no membership for app 1 and app 2
        String jwt4 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .compact();
        createTokenClient().initialize(jwt4)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet())
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet())
                )
                .awaitDone(10, TimeUnit.SECONDS);

        // user 5 - owner for both app 1 and app 2
        String jwt5 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, List.of(m1, m3))
                .compact();
        createTokenClient().initialize(jwt5)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(networkNodeId1))
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId2))
                )
                .awaitDone(10, TimeUnit.SECONDS);
        assertEquals(5, TLAuthzTokenClient.getCacheView().size());
        var cachedUser = TLAuthzTokenClient.getCacheView().values().stream()
                .findFirst().map(claims -> claims.get(USER, User.class)).orElse(new User());
        assertEquals(user.get("id"), cachedUser.getId());
        assertEquals(user.get("email"), cachedUser.getEmail());

        //trying the same token again to verify that is in the cache and no new entry is added to the cache
        createTokenClient().initialize(jwt5)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(networkNodeId1))
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId2))
                )
                .awaitDone(10, TimeUnit.SECONDS);
        assertEquals(5, TLAuthzTokenClient.getCacheView().size());
        var cachedUser1 = TLAuthzTokenClient.getCacheView().values().stream()
                .findFirst().map(claims -> claims.get(USER, User.class)).orElse(new User());
        assertEquals(user.get("id"), cachedUser1.getId());
        assertEquals(user.get("email"), cachedUser1.getEmail());

        // user 6 - no membership for app 1, inactive owner for app 2, partner for app 2
        String jwt6 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, List.of(m4, m6))
                .compact();
        createTokenClient().initialize(jwt6)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet())
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1, app2))
                )
                .awaitDone(10, TimeUnit.SECONDS);
        assertEquals(6, TLAuthzTokenClient.getCacheView().size());
    }

    @Test
    // NOTE: Authz Token V2
    public void testCompanyAndAppMemberships() {
        Map<String, Object> user = generateUser();

        String companyMembershipNodeId = uuid();
        String companyMembershipName = RandomStringUtils.randomAlphabetic(10);
        Map<String, Object> companyMembership = generateCompanyMembership(
                companyMembershipNodeId, companyMembershipName);
        List<Map<String, Object>> companyMemberships = List.of(companyMembership);

        String app1 = uuid();
        String app2 = uuid();
        String networkNodeId1 = uuid();
        String networkNodeId2 = uuid();
        String appName1 = RandomStringUtils.randomAlphabetic(5);
        String appName2 = RandomStringUtils.randomAlphabetic(5);
        String serviceId = uuid();

        List<Map<String, Object>> roles1 = generateAccessRoles(networkNodeId1);
        List<Map<String, Object>> roles2 = generateAccessRoles(networkNodeId2);

        // membership 1 - owner of app 1
        Map<String, Object> m1 = generateAppMembership(app1, networkNodeId1, appName1, serviceId, roles1);
        // membership 2 - partner of app 1
        Map<String, Object> m2 = generateAppMembership(app1, networkNodeId1, appName1, serviceId, roles1);
        // membership 3 - owner of app 2
        Map<String, Object> m3 = generateAppMembership(app2, networkNodeId2, appName2, serviceId, roles2);
        // membership 4 - partner 1 of app 2
        Map<String, Object> m4 = generateAppMembership(app2, networkNodeId1, appName2, serviceId, roles1);
        // membership 5 - partner 2 of app 2
        Map<String, Object> m5 = generateAppMembership(app2, networkNodeId2, appName2, serviceId, roles2);

        // user 1 - owner of app 1, 2 partner of app 2
        List<Map<String, Object>> appMemberships1 = List.of(m1, m4, m5);
        String jwt1 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(companyMembership))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, appMemberships1)
                .compact();
        createTokenClient().initialize(jwt1)
                .doOnSuccess(client -> verifyCompanyMemberships(
                        client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
                .doOnSuccess(client -> verifyAppMemberships(client, appMemberships1))
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(networkNodeId1)))
                .assertValue(client -> verifyMembershipIds(
                        client, app2, appName2, Sets.newHashSet(networkNodeId1, networkNodeId2)))
                .awaitDone(10, TimeUnit.SECONDS);

        // user 2 - partner of app 1, partner of app 2
        List<Map<String, Object>> appMemberships2 = List.of(m2, m4, m5);
        String jwt2 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(companyMembership))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, appMemberships2)
                .compact();
        createTokenClient().initialize(jwt2)
                .doOnSuccess(client -> verifyCompanyMemberships(
                        client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
                .doOnSuccess(client -> verifyAppMemberships(client, appMemberships2))
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(networkNodeId1)))
                .assertValue(client -> verifyMembershipIds(
                        client, app2, appName2, Sets.newHashSet(networkNodeId1, networkNodeId2)))
                .awaitDone(10, TimeUnit.SECONDS);

        // user 3 - no membership for app 1, partner of app 2
        List<Map<String, Object>> appMemberships3 = List.of(m4);
        String jwt3 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(companyMembership))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, appMemberships3)
                .compact();
        createTokenClient().initialize(jwt3)
                .doOnSuccess(client -> verifyCompanyMemberships(
                        client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
                .doOnSuccess(client -> verifyAppMemberships(client, appMemberships3))
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet()))
                .assertValue(client -> verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1)))
                .awaitDone(10, TimeUnit.SECONDS);

        // user 4 - no membership for app 1 and app 2
        String jwt4 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(companyMembership))
                .compact();
        createTokenClient().initialize(jwt4)
                .doOnSuccess(client -> verifyCompanyMemberships(
                        client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet()))
                .assertValue(client -> verifyMembershipIds(client, app2, appName2, Sets.newHashSet()))
                .awaitDone(10, TimeUnit.SECONDS);

        // user 5 - owner for both app 1 and app 2
        List<Map<String, Object>> appMemberships4 = List.of(m1, m3);
        String jwt5 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .claim(USER, user)
                .claim(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(companyMembership))
                .claim(TLAuthzTokenClient.APP_MEMBERSHIPS, appMemberships4)
                .compact();
        createTokenClient().initialize(jwt5)
                .doOnSuccess(client -> verifyCompanyMemberships(
                        client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
                .doOnSuccess(client -> verifyAppMemberships(client, appMemberships4))
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(networkNodeId1)))
                .assertValue(client -> verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId2)))
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    // NOTE: Authz Token V2
    public void testProcessNetworkMembership() {
        runTestProcessNetworkMembershipUsingV4Token(false);
        runTestProcessNetworkMembershipUsingV4Token(true);
    }

    public void runTestProcessNetworkMembershipUsingV4Token(Boolean tokenV4) {
        Map<String, Object> user = generateUser();
        String processNetworkId1 = uuid();
        String processNetworkId2 = uuid();
        String networkNodeId1 = uuid();
        String networkNodeId2 = uuid();
        String processNetworkName1 = RandomStringUtils.randomAlphabetic(5);
        String processNetworkName2 = RandomStringUtils.randomAlphabetic(5);
        String processNetworkOwnerNetworkNodeId = uuid();

        List<Map<String, Object>> roles1 = generateAccessRoles(networkNodeId1, tokenV4);
        List<Map<String, Object>> roles2 = generateAccessRoles(networkNodeId2, tokenV4);

        // membership 1 - processNetworkId1 &  networkNodeId1
        Map<String, Object> m1 = generateProcessNetworkMembership(
                processNetworkId1, networkNodeId1, processNetworkName1, processNetworkOwnerNetworkNodeId, roles1, tokenV4);
        // membership 2 - processNetworkId1 &  networkNodeId2
        Map<String, Object> m2 = generateProcessNetworkMembership(
                processNetworkId1, networkNodeId2, processNetworkName2, processNetworkOwnerNetworkNodeId, roles2, tokenV4);
        // membership 3 - processNetworkId2 &  networkNodeId2
        Map<String, Object> m3 = generateProcessNetworkMembership(
                processNetworkId2, networkNodeId2, processNetworkName2, processNetworkOwnerNetworkNodeId, roles2, tokenV4);

        Map<String, Object> company = generateCompanyMembership(networkNodeId1, RandomStringUtils.randomAlphabetic(10));

        // processNetworkId 1 - link to two networkNodeId (networkNodeId1, networkNodeId2)
        // processNetworkId 2 - link to two networkNodeId (networkNodeId2)
        List<Map<String, Object>> processNetworkMemberships = List.of(m1, m2, m3);

        Map<String, Object> claims = new HashMap<>();
        claims.put(USER, user);
        claims.put(TLAuthzTokenClient.COMPANY_MEMBERSHIPS, List.of(company));
        claims.put(TLAuthzTokenClient.PROCESS_NETWORK_MEMBERSHIPS, processNetworkMemberships);
        if (tokenV4) {
            Map<String, Object> combinedRoles = Stream.of(roles1, roles2)
                    .map(roles -> roles.get(0).entrySet())
                    .flatMap(Collection::stream)
                    .collect(Collectors.toMap(Map.Entry::getKey,
                            Map.Entry::getValue));
            claims.put(TLAuthzTokenClient.ROLES, combinedRoles);
        }

        String jwt1 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), KEYS_AND_SIGNATURE.getValue())
                .addClaims(claims)
                .compact();

        createTokenClient()
                .initialize(jwt1)
                .doOnSuccess(client -> verifyProcessNetworkMemberships(client, processNetworkMemberships, tokenV4))
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyProcessNetworkMembershipIds(client, processNetworkId1, Sets.newHashSet(networkNodeId1, networkNodeId2)))
                .assertValue(client -> verifyProcessNetworkMembershipIds(client, processNetworkId2, Sets.newHashSet(networkNodeId2)))
                .awaitDone(10, TimeUnit.SECONDS);

        var headerInterrnalRequestHeader = new HeadersInternalRequestHeaderV2()
                .withContext(new HeaderContextV2());
        //verify if the opa input can be generated
        createTokenClient()
                .initialize(jwt1)
                .map(cl -> DnpOpaInput.generate(cl.getAuthzClaims(), headerInterrnalRequestHeader, Map.of(), logger))
                .test()
                .assertValue(dnpOpaInput -> !dnpOpaInput.userBelongsToPrometheusCompany())
                .assertNoErrors();
    }

    private boolean verifyMembershipIds(TLAuthzTokenClient client,
                                        String appOwnerId,
                                        String appName,
                                        Set<String> expectedMemberships) {
        return client.getMembershipNetworkNodeId(appOwnerId, appName).equals(expectedMemberships);
    }

    private void verifyCompanyMemberships(TLAuthzTokenClient client,
                                          String networkNodeId,
                                          String name,
                                          int size) {
        List<CompanyMembership> memberships = client.getCompanyMemberships();
        assertThat(memberships.size(), is(size));
        memberships.forEach(membership -> {
            assertThat(membership.name(), is(name));
            assertThat(membership.networkNodeId(), is(networkNodeId));
        });
    }

    private void verifyAppMemberships(TLAuthzTokenClient client, List<Map<String, Object>> expectedMemberships) {
        List<ApplicationMembership> actualMemberships = client.getApplicationMemberships();

        // Verify Service IDs
        List<String> expectedServiceIds = expectedMemberships.stream()
                .map(membership -> (String) membership.get(SERVICE_ID))
                .collect(Collectors.toList());
        List<String> actualServiceIds = actualMemberships.stream()
                .map(ApplicationMembership::serviceId)
                .collect(Collectors.toList());
        assertEquals(expectedServiceIds, actualServiceIds);

        // Verify Network Node IDs
        List<String> expectedNetworkNodeIds = expectedMemberships.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID))
                .collect(Collectors.toList());
        List<String> actualNetworkNodeIds = actualMemberships.stream()
                .map(ApplicationMembership::networkNodeId)
                .collect(Collectors.toList());
        assertEquals(expectedNetworkNodeIds, actualNetworkNodeIds);

        // Verify Application Names
        List<String> expectedAppNames = expectedMemberships.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.MEMBERSHIP_APP_NAME))
                .collect(Collectors.toList());
        List<String> actualAppNames = actualMemberships.stream()
                .map(ApplicationMembership::applicationName)
                .collect(Collectors.toList());
        assertEquals(expectedAppNames, actualAppNames);

        // Verify Application Owners
        List<String> expectedAppOwners = expectedMemberships.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.APP_OWNER_NETWORK_NODE_ID))
                .collect(Collectors.toList());
        List<String> actualAppOwners = actualMemberships.stream()
                .map(ApplicationMembership::applicationOwnerNetworkNodeId)
                .collect(Collectors.toList());
        assertEquals(expectedAppOwners, actualAppOwners);

        // Verify Roles - Note: in this case, each membership contains the same list of roles
        List<Map<String, Object>> expectedRoles = expectedMemberships.stream()
                .map(mem -> (List<Map<String, Object>>) mem.get(ROLES))
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
        actualMemberships.forEach(membership -> verifyRoles(expectedRoles, membership.roles()));
    }

    private static void verifyRoles(List<Map<String, Object>> expectedRoles, TLCollection<AccessRole> actualRoles) {
        // Verify Names
        List<String> expectedNames = expectedRoles.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.COMPANY_NAME))
                .collect(Collectors.toList());
        List<String> actualNames = actualRoles.stream()
                .map(AccessRole::name)
                .collect(Collectors.toList());
        assertTrue(expectedNames.containsAll(actualNames));

        // Verify Network Node IDs
        List<String> expectedNetworkNodeIds = expectedRoles.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.NETWORK_NODE_ID))
                .collect(Collectors.toList());
        List<String> actualNetworkNodeIds = actualRoles.stream()
                .map(AccessRole::networkNodeId)
                .collect(Collectors.toList());
        assertTrue(expectedNetworkNodeIds.containsAll(actualNetworkNodeIds));

        // Verify Permissions - Note: in this case, each role contains the same list of permissions
        List<Map<String, Object>> expectedPermissions = (List<Map<String, Object>>) expectedRoles.get(0).get(PERMISSIONS);
        actualRoles.stream().forEach(role -> verifyPermissions(expectedPermissions, role.permissions()));
    }


    private static void verifyRolesV4(List<String> expectedRoleIds, TLCollection<AccessRole> actualRoles) {
        List<String> actualRoleIds = actualRoles.stream()
                .map(AccessRole::id)
                .collect(Collectors.toList());
        assertTrue(expectedRoleIds.containsAll(actualRoleIds));

    }

    private static void verifyPermissions(List<Map<String, Object>> expectedPermissions,
                                          TLCollection<Permission> actualPermissions) {
        // Verify Permission Names
        List<String> expectedPermissionNames = expectedPermissions.stream()
                .map(membership -> (String) membership.get(PERMISSION_NAME))
                .collect(Collectors.toList());
        List<String> actualPermissionNames = actualPermissions.stream()
                .map(Permission::permissionName)
                .collect(Collectors.toList());
        assertEquals(expectedPermissionNames, actualPermissionNames);

        // Verify Permission Types
        List<String> expectedPermissionTypes = expectedPermissions.stream()
                .map(membership -> (String) membership.get(PERMISSION_TYPE))
                .collect(Collectors.toList());
        List<String> actualPermissionTypes = actualPermissions.stream()
                .map(Permission::permissionType)
                .collect(Collectors.toList());
        assertEquals(expectedPermissionTypes, actualPermissionTypes);
    }

    private static boolean verifyProcessNetworkMembershipIds(TLAuthzTokenClient client,
                                                             String processNetworkId,
                                                             Set<String> expectedMemberships) {
        return client.getProcessNetworkMembershipNetworkNodeIds(processNetworkId).equals(expectedMemberships);
    }

    private static void verifyProcessNetworkMemberships(TLAuthzTokenClient client,
                                                        List<Map<String, Object>> expectedMemberships, Boolean tokenV4) {
        List<ProcessNetworkMembership> actualMemberships = client.getProcessNetworkMemberships();

        // Verify Process Network ID
        List<String> expectedProcessNetworkIds = expectedMemberships.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.PROCESS_NETWORK_ID))
                .collect(Collectors.toList());
        List<String> actualProcessNetworkIds = actualMemberships.stream()
                .map(ProcessNetworkMembership::processNetworkId)
                .collect(Collectors.toList());
        assertEquals(expectedProcessNetworkIds, actualProcessNetworkIds);

        // Verify Process Network Name
        List<String> expectedProcessNetworkNames = expectedMemberships.stream()
                .map(membership -> (String) membership.get(PROCESS_NETWORK_NAME))
                .collect(Collectors.toList());
        List<String> actualProcessNetworkNames = actualMemberships.stream()
                .map(ProcessNetworkMembership::processNetworkName)
                .collect(Collectors.toList());
        assertEquals(expectedProcessNetworkNames, actualProcessNetworkNames);

        // Verify Network Node ID
        List<String> expectedNetworkNodeIds = expectedMemberships.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID))
                .collect(Collectors.toList());
        List<String> actualNetworkNodeIds = actualMemberships.stream()
                .map(ProcessNetworkMembership::networkNodeId)
                .collect(Collectors.toList());
        assertEquals(expectedNetworkNodeIds, actualNetworkNodeIds);

        // Verify Process Network Owner Network Node ID
        List<String> expectedProcessNetworkOwnerNodeIds = expectedMemberships.stream()
                .map(membership -> (String) membership.get(PROCESS_NETWORK_OWNER_NODE_ID))
                .collect(Collectors.toList());
        List<String> actualProcessNetworkOwnerNodeIds = actualMemberships.stream()
                .map(ProcessNetworkMembership::processNetworkOwnerNetworkNodeId)
                .collect(Collectors.toList());
        assertEquals(expectedProcessNetworkOwnerNodeIds, actualProcessNetworkOwnerNodeIds);

        if (tokenV4) {
            List<String> expectedRoles = expectedMemberships.stream()
                    .map(mem -> (List<String>) mem.get(ROLES)).flatMap(Collection::stream)
                    .collect(Collectors.toList());
            actualMemberships.forEach(membership -> verifyRolesV4(expectedRoles, membership.roles()));

            List<String> expectedPartnerNetworkNodeIds = expectedMemberships.stream()
                    .map(mem -> (List<String>) mem.get(PARTNER_NETWORK_NODE_IDS))
                    .flatMap(Collection::stream)
                    .collect(Collectors.toList());
            List<String> actualPartnerNetworkNodeIds = actualMemberships.stream()
                    .map(ProcessNetworkMembership::partnerNetworkNodeIds)
                    .flatMap(TLCollection::stream)
                    .collect(Collectors.toList());
            assertEquals(expectedPartnerNetworkNodeIds, actualPartnerNetworkNodeIds);
            return;
        }
        // Verify Roles - Note: in this case, each membership contains the same list of roles
        List<Map<String, Object>> expectedRoles = expectedMemberships.stream()
                .map(mem -> (List<Map<String, Object>>) mem.get(ROLES))
                .flatMap(Collection::stream)
                .collect(Collectors.toList());
        actualMemberships.forEach(membership -> verifyRoles(expectedRoles, membership.roles()));
    }

    private static Map<String, Object> generateCompany() {
        return Map.of(TLAuthzTokenClient.NETWORK_NODE_ID, uuid(),
                TLAuthzTokenClient.COMPANY_ID, uuid(),
                TLAuthzTokenClient.COMPANY_NAME, RandomStringUtils.randomAlphabetic(10),
                TLAuthzTokenClient.COMPANY_ACTIVE, true);
    }

    private Map<String, Object> generateCompanyMembership(String networkNodeId, String name) {
        return Map.of(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID, networkNodeId,
                TLAuthzTokenClient.COMPANY_ID, uuid(),
                TLAuthzTokenClient.COMPANY_NAME, name,
                TLAuthzTokenClient.COMPANY_ACTIVE, true);
    }

    private static Map<String, Object> generateUser() {
        Map<String, Object> user = Maps.newHashMap();
        user.put(TLAuthzTokenClient.USER_ID, uuid());
        user.put(TLAuthzTokenClient.USER_EMAIL, "test@tracelink.com");
        return user;
    }

    private Map<String, Object> generateAppMembership(String applicationOwner,
                                                      String networkNodeId,
                                                      String applicationName,
                                                      String serviceId,
                                                      List<Map<String, Object>> roles) {
        return generateAppMembership(applicationOwner, networkNodeId, true, applicationName, serviceId, roles);
    }

    private static Map<String, Object> generateAppMembership(String applicationOwner,
                                                             String networkNodeId,
                                                             boolean isActive,
                                                             String applicationName,
                                                             String serviceId,
                                                             List<Map<String, Object>> roles) {
        Map<String, Object> membership = Maps.newHashMap();
        membership.put(TLAuthzTokenClient.APP_OWNER_NETWORK_NODE_ID, applicationOwner); // TODO confirm if this or applicationOwner
        membership.put(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID, networkNodeId);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_ACTIVE, isActive);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_APP_NAME, applicationName);
        membership.put(SERVICE_ID, serviceId);
        membership.put(ROLES, roles);
        return membership;
    }

    private static Map<String, Object> generateProcessNetworkMembership(String processNetworkId,
                                                                        String networkNodeId,
                                                                        String processNetworkName,
                                                                        String processNetworkOwnerNetworkNodeId,
                                                                        List<Map<String, Object>> roles) {
        Map<String, Object> membership = Maps.newHashMap();
        membership.put(TLAuthzTokenClient.PROCESS_NETWORK_ID, processNetworkId);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID, networkNodeId);
        membership.put(PROCESS_NETWORK_NAME, processNetworkName);
        membership.put(PROCESS_NETWORK_OWNER_NODE_ID, processNetworkOwnerNetworkNodeId);
        membership.put(ROLES, roles);
        return membership;
    }

    private static Map<String, Object> generateProcessNetworkMembership(String processNetworkId,
                                                                        String networkNodeId,
                                                                        String processNetworkName,
                                                                        String processNetworkOwnerNetworkNodeId,
                                                                        List<Map<String, Object>> roles,
                                                                        Boolean tokenV4) {

        Map<String, Object> membership = generateProcessNetworkMembership(processNetworkId, networkNodeId, processNetworkName, processNetworkOwnerNetworkNodeId, roles);
        if (tokenV4) {
            membership.put("id", uuid());
            membership.put(PARTNER_NETWORK_NODE_IDS, List.of(uuid(), uuid()));
            List<String> roleIds = roles.stream()
                    .map(Map::keySet)
                    .flatMap(Collection::stream)
                    .collect(Collectors.toList());
            membership.put(ROLES, roleIds);
        }
        return membership;

    }

    private static List<Map<String, Object>> generateAccessRoles(String networkNodeId, Boolean tokenV4) {
        if (!tokenV4) return generateAccessRoles(networkNodeId);
        List<String> roleIds = List.of(uuid(), uuid(), uuid());
        return List.of(roleIds.stream()
                .map(roleMap -> {
                    Map<String, Object> role = Maps.newHashMap();
                    Map<String, Object> roleObj = Maps.newHashMap();
                    roleObj.put("name", "Role - " + RandomStringUtils.randomAlphabetic(5));
                    roleObj.put("applicationActions", List.of("action1", "action2"));
                    roleObj.put("experienceTasks", new ArrayList<>());
                    roleObj.put("custom", new ArrayList<>());
                    roleObj.put("objectOperations", new ArrayList<>());
                    roleObj.put("menus", new ArrayList<>());
                    roleObj.put("menuItems", new ArrayList<>());
                    roleObj.put("objectives", new ArrayList<>());
                    role.put(roleMap, roleObj);
                    return Pair.of(roleMap, roleObj);
                }).collect(Collectors.toMap(Pair::getKey, Pair::getValue)));
    }

    private static List<Map<String, Object>> generateAccessRoles(String networkNodeId) {
        String permissionDisplayName1 = "permission-1";
        String permissionDisplayName2 = "permission-2";
        String permissionDisplayName3 = "permission-3";
        String permissionDisplayName4 = "permission-4";
        String permissionDisplayName5 = "permission-5";
        String permissionDisplayName6 = "permission-6";
        String permissionName1 = "permission-1-xyz";
        String permissionName2 = "permission-2-xyz";
        String permissionName3 = "permission-3-xyz";
        String permissionName4 = "permission-4-xyz";
        String permissionName5 = "permission-5-xyz";
        String permissionName6 = "permission-6-xyz";
        String permissionType1 = AuthzConstants.PermissionType.APPLICATION_ACTION;
        String permissionType2 = AuthzConstants.PermissionType.EXPERIENCE_TASK;
        String permissionType3 = AuthzConstants.PermissionType.OBJECT_OPERATION;
        String permissionType4 = AuthzConstants.PermissionType.MENU;
        String permissionType5 = AuthzConstants.PermissionType.MENU_ITEM;
        String permissionType6 = AuthzConstants.PermissionType.OBJECTIVE;

        String roleName1 = "role-1";
        String roleName2 = "role-2";

        // Generate permissions for roles
        Map<String, Object> permission1 = generatePermission(
                permissionDisplayName1, permissionName1, permissionType1, true);
        Map<String, Object> permission2 = generatePermission(
                permissionDisplayName2, permissionName2, permissionType2, false);
        Map<String, Object> permission3 = generatePermission(
                permissionDisplayName3, permissionName3, permissionType3, false);
        Map<String, Object> permission4 = generatePermission(
                permissionDisplayName4, permissionName4, permissionType4, false);
        Map<String, Object> permission5 = generatePermission(
                permissionDisplayName5, permissionName5, permissionType5, false);
        Map<String, Object> permission6 = generatePermission(
                permissionDisplayName6, permissionName6, permissionType6, false);
        List<Map<String, Object>> permissions = new ArrayList<>();
        permissions.add(permission1);
        permissions.add(permission2);
        permissions.add(permission3);
        permissions.add(permission4);
        permissions.add(permission5);
        permissions.add(permission6);

        // Generate roles
        Map<String, Object> role1 = generateAccessRole(roleName1, networkNodeId, permissions);
        Map<String, Object> role2 = generateAccessRole(roleName2, networkNodeId, permissions);
        List<Map<String, Object>> roles = new ArrayList<>();
        roles.add(role1);
        roles.add(role2);
        return roles;
    }

    private static Map<String, Object> generateAccessRole(String name,
                                                          String networkNodeId,
                                                          List<Map<String, Object>> permissions) {
        Map<String, Object> role = Maps.newHashMap();
        role.put("id", uuid());
        role.put(TLAuthzTokenClient.COMPANY_NAME, name);
        role.put(TLAuthzTokenClient.NETWORK_NODE_ID, networkNodeId);
        role.put(PERMISSIONS, permissions);
        return role;
    }

    private static Map<String, Object> generatePermission(String displayName,
                                                          String permissionName,
                                                          String permissionType,
                                                          Boolean isAdministrationOnly) {
        Map<String, Object> permission = Maps.newHashMap();
        permission.put(DISPLAY_NAME, displayName);
        permission.put(PERMISSION_NAME, permissionName);
        permission.put(PERMISSION_TYPE, permissionType);
        permission.put(IS_ADMINISTRATION_ONLY, isAdministrationOnly);
        return permission;
    }

    private static TLAuthzTokenClient createTokenClient() {
        return createTokenClient(null);
    }

    private static TLAuthzTokenClient createTokenClient(VaultKeyLoader vaultKeyLoader) {
        return createTokenClientAndGetContextBuilder(vaultKeyLoader).getRight();
    }

    private static Pair<DnpContextBuilder, TLAuthzTokenClient> createTokenClientAndGetContextBuilder(VaultKeyLoader vaultKeyLoader) {
        var vaultLoader = ObjectUtils.getIfNull(vaultKeyLoader, TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER);
        var contxtBuilder = AuthzTokenRefresherTest.createBuilderFixture().originalBuilder;
        Mockito.when(contxtBuilder.getVaultKeyLoader()).thenReturn(vaultLoader);
        return Pair.of(contxtBuilder, new TLAuthzTokenClient(contxtBuilder));
    }
}
