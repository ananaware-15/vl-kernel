package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.utils.ResourceUtils;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import org.joda.time.DateTime;

import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Map;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * The local authz client factory.
 */
class LocalAuthzTokenClientFactory implements AuthzTokenClientFactory {

    private static final String LOCAL_AUTHZ_TOKEN = "localAuthZToken";
    private static final String LOCAL_USER_ID = "localUserId";
    private static final String LOCAL_USER_EMAIL = "localUserEmail";
    private static final String LOCAL_COMPANY_ID = "localCompanyId";
    private static final String SUB_UUID = "$UUID$";
    private final KeyPair keyPair;
    private final String generatedAuthToken;

    LocalAuthzTokenClientFactory() {
        SignatureAlgorithm signatureAlgorithm = SignatureAlgorithm.RS256;
        keyPair = Keys.keyPairFor(signatureAlgorithm);

        String data = ResourceUtils.loadResource("/localAuthData.json")
                .replace("$USER_ID$", System.getProperty(LOCAL_USER_ID, uuid()))
                .replace("$USER_EMAIL$", System.getProperty(LOCAL_USER_EMAIL, "test@tracelink.com"))
                .replace("$COMPANY_ID$", System.getProperty(LOCAL_COMPANY_ID, uuid()));

        int count = StringUtils.countMatches(data, SUB_UUID);
        String[] searchList = IntStream.range(0, count).mapToObj(i -> SUB_UUID).toArray(String[]::new);
        String[] replacementList = IntStream.range(0, count).mapToObj(i -> uuid()).toArray(String[]::new);
        String authzClaims = StringUtils.replaceEach(data, searchList, replacementList);

        generatedAuthToken = generateToken(keyPair.getPrivate(), signatureAlgorithm, authzClaims);
    }

    /**
     * Returns an instance of TLAuthzTokenClient configured for local development.
     *
     * @param logger     - Context logger
     * @param authzToken - AuthZ token
     * @param vaultKeyLoader - The vaultKey loader
     * @return An initialized TLAuthzTokenClient instance
     */
    public Single<TLAuthzTokenClient> getInstance(ContextLogger logger, String authzToken,
                VaultKeyLoader vaultKeyLoader) {
        return new TLAuthzTokenClient(this::getCachedKeyFactory, this::getRefreshKeyFactory, vaultKeyLoader, logger)
                .initialize(generatedAuthToken);
    }

    private Single<PublicKey> getCachedKeyFactory(VaultKeyLoader vaultKeyLoader) {
        return Single.just(keyPair.getPublic());
    }

    private Single<PublicKey> getRefreshKeyFactory(VaultKeyLoader vaultKeyLoader) {
        return Single.just(keyPair.getPublic());
    }

    @SuppressWarnings("unchecked")
    private String generateToken(PrivateKey privateKey,
                                 SignatureAlgorithm signatureAlgorithm,
                                 String authzClaims) {
        String token = System.getProperty(LOCAL_AUTHZ_TOKEN);
        if (StringUtils.isEmpty(token)) {
            Claims claims = Jwts.claims();
            claims.putAll(Json.decodeValue(authzClaims, Map.class));

            token = Jwts.builder()
                    .setExpiration(DateTime.now().plusHours(8).toDate())
                    .setIssuedAt(DateTime.now().toDate())
                    .signWith(privateKey, signatureAlgorithm)
                    .setClaims(claims)
                    .compact();
        }

        return token;
    }
}
