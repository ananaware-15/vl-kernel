package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.NoOpPublicKeyLoader;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.utils.ResourceUtils;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.joda.time.DateTime;

import java.security.KeyPair;
import java.util.Map;
import java.util.stream.IntStream;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * The local authz client factory.
 */
public class LocalAuthzTokenClientFactory implements AuthzTokenClientFactory {

    private static final String LOCAL_AUTHZ_TOKEN = "localAuthZToken";
    private static final String LOCAL_USER_ID = "localUserId";
    private static final String LOCAL_USER_EMAIL = "localUserEmail";
    private static final String LOCAL_COMPANY_ID = "localCompanyId";
    private static final String SUB_UUID = "$UUID$";
    public static final Pair<KeyPair, SignatureAlgorithm> KEYS_AND_SIGNATURE = Pair.of(
            Keys.keyPairFor(SignatureAlgorithm.RS256), SignatureAlgorithm.RS256);
    private final String generatedAuthToken;

    LocalAuthzTokenClientFactory() {
        String data = ResourceUtils.loadResource("/localAuthData.json")
                .replace("$USER_ID$", System.getProperty(LOCAL_USER_ID, uuid()))
                .replace("$USER_EMAIL$", System.getProperty(LOCAL_USER_EMAIL, "test@tracelink.com"))
                .replace("$COMPANY_ID$", System.getProperty(LOCAL_COMPANY_ID, uuid()));

        int count = StringUtils.countMatches(data, SUB_UUID);
        String[] searchList = IntStream.range(0, count).mapToObj(i -> SUB_UUID).toArray(String[]::new);
        String[] replacementList = IntStream.range(0, count).mapToObj(i -> uuid()).toArray(String[]::new);
        String authzClaims = StringUtils.replaceEach(data, searchList, replacementList);

        generatedAuthToken = generateToken(authzClaims);
    }

    /**
     * Returns an instance of TLAuthzTokenClient configured for local development.
     *
     * @param logger         - Context logger
     * @param authzToken     - AuthZ token
     * @param vaultKeyLoader - The vaultKey loader
     * @return An initialized TLAuthzTokenClient instance
     */
    public Single<TLAuthzTokenClient> getInstance(ContextLogger logger, String authzToken,
                                                  VaultKeyLoader vaultKeyLoader) {
        var tokenToUse = vaultKeyLoader instanceof NoOpPublicKeyLoader ? authzToken : generatedAuthToken;
        return new TLAuthzTokenClient(vaultKeyLoader, logger)
                .initialize(tokenToUse);
    }

    @SuppressWarnings("unchecked")
    private String generateToken(String authzClaims) {
        String token = System.getProperty(LOCAL_AUTHZ_TOKEN);
        if (StringUtils.isEmpty(token)) {
            Claims claims = Jwts.claims();
            claims.putAll(Json.decodeValue(authzClaims, Map.class));

            token = Jwts.builder()
                    .setExpiration(DateTime.now().plusHours(8).toDate())
                    .setIssuedAt(DateTime.now().toDate())
                    .signWith(KEYS_AND_SIGNATURE.getLeft().getPrivate(), KEYS_AND_SIGNATURE.getRight())
                    .setClaims(claims)
                    .compact();
        }

        return token;
    }
}
