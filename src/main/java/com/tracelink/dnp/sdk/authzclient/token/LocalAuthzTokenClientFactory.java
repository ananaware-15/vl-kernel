package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.joda.time.DateTime;

import java.security.KeyPair;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

/**
 * The local authz client factory.
 */
class LocalAuthzTokenClientFactory implements AuthzTokenClientFactory {

    private final KeyPair keyPair;
    private final String generatedAuthToken;
    private static final String LOCAL_AUTHZ_TOKEN = "LOCAL_AUTHZ_TOKEN";
    private String defaultLocalAuthzToken = "{\"User\":{\"id\":\"" + uuid() + "\","
            + "\"email\":\"test@tracelink.com\",\"givenName\":\"  test\",\"surname\":\"test\",\"active\":true},"
            + "\"AccessRoles\":[],\"Companies\":[],\"Memberships\":[],"
            + "\"LicensedApplicationIds\":[],\"ProvidedApplicationIds\":[]}";

    LocalAuthzTokenClientFactory() {
        SignatureAlgorithm signatureAlgorithm = SignatureAlgorithm.RS256;
        keyPair = Keys.keyPairFor(signatureAlgorithm);
        generatedAuthToken = generateToken(keyPair.getPrivate(), signatureAlgorithm);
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

    private String generateToken(PrivateKey privateKey, SignatureAlgorithm signatureAlgorithm) {
        // TODO: Generate JWT claims based on localConfig overrides
        Claims claims = Jwts.claims();
        String localAuthzToken = Optional.ofNullable(System.getenv(LOCAL_AUTHZ_TOKEN)).orElse(defaultLocalAuthzToken);
        claims.putAll(Json.decodeValue(localAuthzToken, Map.class));

        return Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(privateKey, signatureAlgorithm)
                .setClaims(claims)
                .compact();
    }
}
