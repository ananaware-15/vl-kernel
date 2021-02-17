package com.tracelink.dnp.sdk.authzclient.token;

import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.tracelink.dnp.api.context.headers.membership.AccessRole;
import com.tracelink.dnp.api.context.headers.membership.ApplicationMembership;
import com.tracelink.dnp.api.context.headers.membership.CompanyMembership;
import com.tracelink.dnp.api.context.headers.membership.Permission;
import com.tracelink.dnp.api.context.headers.membership.ProcessNetworkMembership;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.AccessDeniedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.vault.PublicKeyFactory;
import com.tracelink.dnp.sdk.exceptions.InternalKeyMismatchException;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jws;
import io.jsonwebtoken.JwtParser;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.impl.DefaultClaims;
import io.jsonwebtoken.security.Keys;
import io.jsonwebtoken.security.SignatureException;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.StringUtils;
import org.joda.time.DateTime;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.security.Key;
import java.security.KeyPair;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mock;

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

    @Mock
    private ContextLogger logger;

    private KeyPair defaultKeyPair;
    private PublicKeyFactory defaultKeyFactory;

    @Before
    public void beforeEach() {
        logger = mock(ContextLogger.class);

        defaultKeyPair = Keys.keyPairFor(SignatureAlgorithm.RS256);
        defaultKeyFactory = (vaultKeyLoader -> Single.just(defaultKeyPair.getPublic()));
    }

    @Test
    public void testInitializeSuccessFull() {
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger);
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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
                TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger);
        Single<TLAuthzTokenClient> clientTry = tknClient.initialize(StringUtils.EMPTY);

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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
            vaultKeyLoader, logger);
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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
            vaultKeyLoader, logger);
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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);

        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .compact();

        TLAuthzTokenClient tknClient = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
            vaultKeyLoader, logger);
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
    public void testInitializeFailMissingPublicKey() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        TLAuthzTokenClient client = new TLAuthzTokenClient(
                vault -> Single.error(new IllegalArgumentException("Expected")),
                defaultKeyFactory,
                vaultKeyLoader,
                logger);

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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Single<TLAuthzTokenClient> clientTry =
                    new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, vaultKeyLoader, logger)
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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().minusHours(1).toDate())
                .setIssuedAt(DateTime.now().minusHours(2).toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .compact();

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
                .initialize(jwt);

        clientTry
                    .doOnError(err -> {
                        assertThat(err, is(instanceOf(AccessDeniedException.class)));
                    })
                    .test()
                    .assertError(AccessDeniedException.class)
                    .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    public void testInitializeFailTooManyCompanies() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        String jwt = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, generateUser())
                .claim(TLAuthzTokenClient.COMPANIES, List.of(generateCompany(), generateCompany()))
                .compact();

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        String jwt = Jwts.builder()
            .setExpiration(DateTime.now().plusHours(1).toDate())
            .setIssuedAt(DateTime.now().toDate())
            .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
            .claim(TLAuthzTokenClient.USER, generateUser())
            .claim(TLAuthzTokenClient.TOKEN_V2_COMPANY_MEMBERSHIPS, List.of(generateCompany(), generateCompany()))
            .compact();

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
            vaultKeyLoader, logger)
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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();

        Jws<Claims> jwsClaims = setupJwtMocking();
        Claims claims = new DefaultClaims(Map.of(
                "exp", 1591198212,
                "iat", 1591194612,
                TLAuthzTokenClient.USER, user,
                TLAuthzTokenClient.COMPANIES, List.of(company)));
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenReturn(claims);

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
                .initialize("token");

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
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Jws<Claims> jwsClaims = setupJwtMocking();
        PowerMockito.when(jwsClaims.getBody()).thenThrow(new SignatureException("Expected")).thenThrow(new SignatureException("Expected"));

        Single<TLAuthzTokenClient> clientTry = new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory,
                    vaultKeyLoader, logger)
                .initialize("token");

        clientTry
                    .doOnError(err -> {
                        assertThat(err, is(instanceOf(InternalKeyMismatchException.class)));
                    })
                    .test()
                    .assertError(InternalKeyMismatchException.class)
                    .awaitDone(10, TimeUnit.SECONDS);

    }

    @Test
    public void testMembership() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();
        String app1 = uuid();
        String app2 = uuid();
        String networkNodeId1 = uuid();
        String networkNodeId2 = uuid();
        String appName1 = RandomStringUtils.randomAlphabetic(5);
        String appName2 = RandomStringUtils.randomAlphabetic(5);
        // membership 1 - owner of app 1
        Map<String, Object> m1 = generateMembership(app1, app1, true, appName1);
        // membership 2 - partner of app 1
        Map<String, Object> m2 = generateMembership(app1, networkNodeId1, true, appName1);
        // membership 3 - owner of app 2
        Map<String, Object> m3 = generateMembership(app2, app2, true, appName2);
        // membership 4 - partner 1 of app 2
        Map<String, Object> m4 = generateMembership(app2, networkNodeId1, true, appName2);
        // membership 5 - partner 2 of app 2
        Map<String, Object> m5 = generateMembership(app2, networkNodeId2, true, appName2);
        // membership 6 - inactive owner for app 2
        Map<String, Object> m6 = generateMembership(app2, app2, false, appName2);

        // user 1 - owner of app 1, 2 partner of app 2
        String jwt1 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .claim(TLAuthzTokenClient.MEMBERSHIPS, List.of(m1, m4, m5))
                .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt1)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(app1))
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1, networkNodeId2))
                )
                .awaitDone(10, TimeUnit.SECONDS);

        // user 2 - partner of app 1, partner of app 2
        String jwt2 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .claim(TLAuthzTokenClient.MEMBERSHIPS, List.of(m2, m4, m5))
                .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt2)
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
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .claim(TLAuthzTokenClient.MEMBERSHIPS, List.of(m4))
                .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt3)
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
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt4)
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
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .claim(TLAuthzTokenClient.MEMBERSHIPS, List.of(m1, m3))
                .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt5)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(app1))
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(app2))
                )
                .awaitDone(10, TimeUnit.SECONDS);

        // user 6 - no membership for app 1, inactive owner for app 2, partner for app 2
        String jwt6 = Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, user)
                .claim(TLAuthzTokenClient.COMPANIES, List.of(company))
                .claim(TLAuthzTokenClient.MEMBERSHIPS, List.of(m4, m6))
                .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt6)
                .test()
                .assertNoErrors()
                .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet())
                        && verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1))
                )
                .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    // NOTE: Authz Token V2
    public void testCompanyAndAppMemberships() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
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

        List<Map<String, Object>> roles = generateAccessRoles();

        // membership 1 - owner of app 1
        Map<String, Object> m1 = generateAppMembership(app1, app1, appName1, serviceId, roles);
        // membership 2 - partner of app 1
        Map<String, Object> m2 = generateAppMembership(app1, networkNodeId1, appName1, serviceId, roles);
        // membership 3 - owner of app 2
        Map<String, Object> m3 = generateAppMembership(app2, app2, appName2, serviceId, roles);
        // membership 4 - partner 1 of app 2
        Map<String, Object> m4 = generateAppMembership(app2, networkNodeId1, appName2, serviceId, roles);
        // membership 5 - partner 2 of app 2
        Map<String, Object> m5 = generateAppMembership(app2, networkNodeId2,appName2, serviceId, roles);

        // user 1 - owner of app 1, 2 partner of app 2
        List<Map<String, Object>> appMemberships1 = List.of(m1, m4, m5);
        String jwt1 = Jwts.builder()
            .setExpiration(DateTime.now().plusHours(1).toDate())
            .setIssuedAt(DateTime.now().toDate())
            .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
            .claim(TLAuthzTokenClient.USER, user)
            .claim(TLAuthzTokenClient.TOKEN_V2_COMPANY_MEMBERSHIPS, List.of(companyMembership))
            .claim(TLAuthzTokenClient.TOKEN_V2_APP_MEMBERSHIPS, appMemberships1)
            .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt1)
            .doOnSuccess(client -> verifyCompanyMemberships(
                    client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
            .doOnSuccess(client -> verifyAppMemberships(client, appMemberships1))
            .test()
            .assertNoErrors()
            .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(app1)))
            .assertValue(client -> verifyMembershipIds(
                    client, app2, appName2, Sets.newHashSet(networkNodeId1, networkNodeId2)))
            .awaitDone(10, TimeUnit.SECONDS);

        // user 2 - partner of app 1, partner of app 2
        List<Map<String, Object>> appMemberships2 = List.of(m2, m4, m5);
        String jwt2 = Jwts.builder()
            .setExpiration(DateTime.now().plusHours(1).toDate())
            .setIssuedAt(DateTime.now().toDate())
            .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
            .claim(TLAuthzTokenClient.USER, user)
            .claim(TLAuthzTokenClient.TOKEN_V2_COMPANY_MEMBERSHIPS, List.of(companyMembership))
            .claim(TLAuthzTokenClient.TOKEN_V2_APP_MEMBERSHIPS, appMemberships2)
            .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt2)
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
            .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
            .claim(TLAuthzTokenClient.USER, user)
            .claim(TLAuthzTokenClient.TOKEN_V2_COMPANY_MEMBERSHIPS, List.of(companyMembership))
            .claim(TLAuthzTokenClient.TOKEN_V2_APP_MEMBERSHIPS, appMemberships3)
            .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt3)
            .doOnSuccess(client -> verifyCompanyMemberships(
                    client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
            .doOnSuccess(client -> verifyAppMemberships(client, appMemberships3))
            .test()
            .assertNoErrors()
            .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet()))
            .assertValue(client -> verifyMembershipIds(client, app2, appName2, Sets.newHashSet(networkNodeId1)))
            .assertValue(client -> companyMemberships.size() == client.getCompanyMemberships().size())
            .awaitDone(10, TimeUnit.SECONDS);

        // user 4 - no membership for app 1 and app 2
        String jwt4 = Jwts.builder()
            .setExpiration(DateTime.now().plusHours(1).toDate())
            .setIssuedAt(DateTime.now().toDate())
            .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
            .claim(TLAuthzTokenClient.USER, user)
            .claim(TLAuthzTokenClient.TOKEN_V2_COMPANY_MEMBERSHIPS, List.of(companyMembership))
            .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt4)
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
            .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
            .claim(TLAuthzTokenClient.USER, user)
            .claim(TLAuthzTokenClient.TOKEN_V2_COMPANY_MEMBERSHIPS, List.of(companyMembership))
            .claim(TLAuthzTokenClient.TOKEN_V2_APP_MEMBERSHIPS, appMemberships4)
            .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt5)
            .doOnSuccess(client -> verifyCompanyMemberships(
                    client, companyMembershipNodeId, companyMembershipName, companyMemberships.size()))
            .doOnSuccess(client -> verifyAppMemberships(client, appMemberships4))
            .test()
            .assertNoErrors()
            .assertValue(client -> verifyMembershipIds(client, app1, appName1, Sets.newHashSet(app1)))
            .assertValue(client -> verifyMembershipIds(client, app2, appName2, Sets.newHashSet(app2)))
            .assertValue(client -> companyMemberships.size() == client.getCompanyMemberships().size())
            .awaitDone(10, TimeUnit.SECONDS);
    }

    @Test
    // NOTE: Authz Token V2
    public void testProcessNetworkMembership() {
        VaultKeyLoader vaultKeyLoader = mock(VaultKeyLoader.class);
        Map<String, Object> user = generateUser();
        Map<String, Object> company = generateCompany();
        String processNetworkId1 = uuid();
        String processNetworkId2 = uuid();
        String networkNodeId1 = uuid();
        String networkNodeId2 = uuid();
        String processNetworkName1 = RandomStringUtils.randomAlphabetic(5);
        String processNetworkName2 = RandomStringUtils.randomAlphabetic(5);
        String processNetworkOwnerNetworkNodeId = uuid();

        List<Map<String, Object>> roles = generateAccessRoles();

        // membership 1 - processNetworkId1 &  networkNodeId1
        Map<String, Object> m1 = generateProcessNetworkMembership(
                processNetworkId1, networkNodeId1, processNetworkName1, processNetworkOwnerNetworkNodeId, roles);
        // membership 2 - processNetworkId1 &  networkNodeId1
        Map<String, Object> m2 = generateProcessNetworkMembership(
                processNetworkId1, networkNodeId2, processNetworkName2, processNetworkOwnerNetworkNodeId, roles);
        // membership 3 - processNetworkId2 &  networkNodeId2
        Map<String, Object> m3 = generateProcessNetworkMembership(
                processNetworkId2, networkNodeId1, processNetworkName1, processNetworkOwnerNetworkNodeId, roles);
        // membership 4 - processNetworkId2 &  networkNodeId2
        Map<String, Object> m4 = generateProcessNetworkMembership(
                processNetworkId2, networkNodeId2, processNetworkName2, processNetworkOwnerNetworkNodeId, roles);

        // processNetworkId 1 - link to two networkNodeId (networkNodeId1, networkNodeId2)
        // processNetworkId 2 - link to two networkNodeId (networkNodeId2)
        List<Map<String, Object>> processNetworkMemberships = List.of(m1, m2, m4);
        String jwt1 = Jwts.builder()
            .setExpiration(DateTime.now().plusHours(1).toDate())
            .setIssuedAt(DateTime.now().toDate())
            .signWith(defaultKeyPair.getPrivate(), SignatureAlgorithm.RS256)
            .claim(TLAuthzTokenClient.USER, user)
            .claim(TLAuthzTokenClient.TOKEN_V2_COMPANY_MEMBERSHIPS, List.of(company))
            .claim(TLAuthzTokenClient.TOKEN_V2_PROCESS_NETWORK_MEMBERSHIPS, processNetworkMemberships)
            .compact();
        createTokenClient(vaultKeyLoader).initialize(jwt1)
            .doOnSuccess(client -> verifyProcessNetworkMemberships(client, processNetworkMemberships))
            .test()
            .assertNoErrors()
            .assertValue(client -> verifyProcessNetworkMembershipIds(client, processNetworkId1, Sets.newHashSet(networkNodeId1, networkNodeId2)))
            .assertValue(client -> verifyProcessNetworkMembershipIds(client, processNetworkId2, Sets.newHashSet(networkNodeId2)))
            .awaitDone(10, TimeUnit.SECONDS);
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
                .map(membership -> (String) membership.get(TLAuthzTokenClient.TOKEN_V2_APP_OWNER_NETWORK_NODE_ID))
                .collect(Collectors.toList());
        List<String> actualAppOwners = actualMemberships.stream()
                .map(ApplicationMembership::applicationOwner)
                .collect(Collectors.toList());
        // assertEquals(expectedAppOwners, actualAppOwners); // TODO fix

        // Verify Roles - Note: in this case, each membership contains the same list of roles
        List<Map<String, Object>> expectedRoles = (List<Map<String, Object>>) expectedMemberships.get(0).get(ROLES);
        actualMemberships.forEach(membership -> verifyRoles(expectedRoles, membership.roles()));
    }

    private void verifyRoles(List<Map<String, Object>> expectedRoles, List<AccessRole> actualRoles) {
        // Verify Names
        List<String> expectedNames = expectedRoles.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.COMPANY_NAME))
                .collect(Collectors.toList());
        List<String> actualNames = actualRoles.stream()
                .map(AccessRole::name)
                .collect(Collectors.toList());
        assertEquals(expectedNames, actualNames);

        // Verify Network Node IDs
        List<String> expectedNetworkNodeIds = expectedRoles.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.TOKEN_V2_NETWORK_NODE_ID))
                .collect(Collectors.toList());
        List<String> actualNetworkNodeIds = actualRoles.stream()
                .map(AccessRole::networkNodeId)
                .collect(Collectors.toList());
        assertEquals(expectedNetworkNodeIds, actualNetworkNodeIds);

        // Verify Permissions - Note: in this case, each role contains the same list of permissions
        List<Map<String, Object>> expectedPermissions = (List<Map<String, Object>>) expectedRoles.get(0).get(PERMISSIONS);
        actualRoles.forEach(role -> verifyPermissions(expectedPermissions, role.permissions()));
    }

    private void verifyPermissions(List<Map<String, Object>> expectedPermissions,
                                   List<Permission> actualPermissions) {
        // Verify Display Names
        List<String> expectedDisplayNames = expectedPermissions.stream()
                .map(membership -> (String) membership.get(DISPLAY_NAME))
                .collect(Collectors.toList());
        List<String> actualDisplayNames = actualPermissions.stream()
                .map(Permission::displayName)
                .collect(Collectors.toList());
        assertEquals(expectedDisplayNames, actualDisplayNames);

        // Verify Permission Names
        List<String> expectedPermissionNames = expectedPermissions.stream()
                .map(membership -> (String) membership.get(PERMISSION_NAME))
                .collect(Collectors.toList());
        List<String> actualPermissionNames = actualPermissions.stream()
                .map(Permission::permissionName)
                .collect(Collectors.toList());
        assertEquals(expectedPermissionNames, actualPermissionNames);

        // Verify Is Administration Only flags
        List<Boolean> expectedIsAdministrationOnly = expectedPermissions.stream()
                .map(membership -> (Boolean) membership.get(IS_ADMINISTRATION_ONLY))
                .collect(Collectors.toList());
        List<Boolean> actualIsAdministrationOnly = actualPermissions.stream()
                .map(Permission::isAdministrationOnly)
                .collect(Collectors.toList());
        assertEquals(expectedIsAdministrationOnly, actualIsAdministrationOnly);

        // Verify Permission Types
        List<String> expectedPermissionTypes = expectedPermissions.stream()
                .map(membership -> (String) membership.get(PERMISSION_TYPE))
                .collect(Collectors.toList());
        List<String> actualPermissionTypes = actualPermissions.stream()
                .map(Permission::permissionType)
                .collect(Collectors.toList());
        assertEquals(expectedPermissionTypes, actualPermissionTypes);
    }

    private boolean verifyProcessNetworkMembershipIds(TLAuthzTokenClient client,
                                                      String processNetworkId,
                                                      Set<String> expectedMemberships) {
        return client.getProcessNetworkMembershipNetworkNodeIds(processNetworkId).equals(expectedMemberships);
    }

    private void verifyProcessNetworkMemberships(TLAuthzTokenClient client,
                                                 List<Map<String, Object>> expectedMemberships) {
        List<ProcessNetworkMembership> actualMemberships = client.getProcessNetworkMemberships();

        // Verify Process Network ID
        List<String> expectedProcessNetworkIds = expectedMemberships.stream()
                .map(membership -> (String) membership.get(TLAuthzTokenClient.TOKEN_V2_PROCESS_NETWORK_ID))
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

        // Verify Roles - Note: in this case, each membership contains the same list of roles
        List<Map<String, Object>> expectedRoles = (List<Map<String, Object>>) expectedMemberships.get(0).get(ROLES);
        actualMemberships.forEach(membership -> verifyRoles(expectedRoles, membership.roles()));
    }

    private TLAuthzTokenClient createTokenClient(VaultKeyLoader vaultKeyLoader) {
        return new TLAuthzTokenClient(defaultKeyFactory, defaultKeyFactory, vaultKeyLoader, logger);
    }

    private Map<String, Object> generateCompany() {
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

    private Map<String, Object> generateUser() {
        Map<String, Object> user = Maps.newHashMap();
        user.put(TLAuthzTokenClient.USER_ID, uuid());
        user.put(TLAuthzTokenClient.USER_EMAIL, "test@tracelink.com");
        return user;
    }

    private Map<String, Object> generateMembership(String applicationOwner, String networkNodeId, boolean isActive, String applicationName) {
        Map<String, Object> membership = Maps.newHashMap();
        membership.put(TLAuthzTokenClient.MEMBERSHIP_APP_OWNER, applicationOwner);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID, networkNodeId);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_ACTIVE, isActive);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_APP_NAME, applicationName);
        return membership;
    }

    private Map<String, Object> generateAppMembership(String applicationOwner,
                                                      String networkNodeId,
                                                      String applicationName,
                                                      String serviceId,
                                                      List<Map<String, Object>> roles) {
        Map<String, Object> membership = Maps.newHashMap();
        membership.put(TLAuthzTokenClient.TOKEN_V2_APP_OWNER_NETWORK_NODE_ID, applicationOwner); // TODO confirm if this or applicationOwner
        membership.put(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID, networkNodeId);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_APP_NAME, applicationName);
        membership.put(SERVICE_ID, serviceId);
        membership.put(ROLES, roles);
        return membership;
    }

    private Map<String, Object> generateProcessNetworkMembership(String processNetworkId,
                                                                 String networkNodeId,
                                                                 String processNetworkName,
                                                                 String processNetworkOwnerNetworkNodeId,
                                                                 List<Map<String, Object>> roles) {
        Map<String, Object> membership = Maps.newHashMap();
        membership.put(TLAuthzTokenClient.TOKEN_V2_PROCESS_NETWORK_ID, processNetworkId);
        membership.put(TLAuthzTokenClient.MEMBERSHIP_NETWORK_NODE_ID, networkNodeId);
        membership.put(PROCESS_NETWORK_NAME, processNetworkName);
        membership.put(PROCESS_NETWORK_OWNER_NODE_ID, processNetworkOwnerNetworkNodeId);
        membership.put(ROLES, roles);
        return membership;
    }

    private List<Map<String, Object>> generateAccessRoles() {
        String permissionDisplayName1 = "permission-1";
        String permissionDisplayName2 = "permission-2";
        String permissionName1 = "permission-1-xyz";
        String permissionName2 = "permission-2-xyz";
        String permissionType1 = "type-1";
        String permissionType2 = "type-2";

        String roleName1 = "role-1";
        String roleName2 = "role-2";
        String roleNetworkNodeId1 = uuid();
        String roleNetworkNodeId2 = uuid();

        // Generate permissions for app membership roles
        Map<String, Object> permission1 = generatePermission(
                permissionDisplayName1, permissionName1, permissionType1, true);
        Map<String, Object> permission2 = generatePermission(
                permissionDisplayName2, permissionName2, permissionType2, false);
        List<Map<String, Object>> permissions = new ArrayList<>();
        permissions.add(permission1);
        permissions.add(permission2);

        // Generate app membership roles
        Map<String, Object> role1 = generateAccessRole(roleName1, roleNetworkNodeId1, permissions);
        Map<String, Object> role2 = generateAccessRole(roleName2, roleNetworkNodeId2, permissions);
        List<Map<String, Object>> roles = new ArrayList<>();
        roles.add(role1);
        roles.add(role2);
        return roles;
    }

    private Map<String, Object> generateAccessRole(String name,
                                                   String networkNodeId,
                                                   List<Map<String, Object>> permissions) {
        Map<String, Object> role = Maps.newHashMap();
        role.put(TLAuthzTokenClient.COMPANY_NAME, name);
        role.put(TLAuthzTokenClient.TOKEN_V2_NETWORK_NODE_ID, networkNodeId);
        role.put(PERMISSIONS, permissions);
        return role;
    }

    private Map<String, Object> generatePermission(String displayName,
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

    @SuppressWarnings("unchecked")
    private Jws<Claims> setupJwtMocking() {
        JwtParser jwtParser = mock(JwtParser.class);
        PowerMockito.when(jwtParser.setSigningKey(any(Key.class))).thenReturn(jwtParser);

        PowerMockito.mockStatic(Jwts.class);
        PowerMockito.when(Jwts.parser()).thenReturn(jwtParser);

        Jws<Claims> jwsClaims = mock(Jws.class);
        PowerMockito.when(jwtParser.parseClaimsJws(anyString())).thenReturn(jwsClaims);

        return jwsClaims;
    }
}
