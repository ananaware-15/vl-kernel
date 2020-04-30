package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.SignatureAlgorithm;
import io.jsonwebtoken.security.Keys;
import org.joda.time.DateTime;

import java.security.KeyPair;
import java.security.PrivateKey;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Local provider for authz token.
 */
class LocalAuthzTokenClientProvider {

    public TLAuthzTokenClient getInstance(DnpContextBuilder builder) {
        KeyPair keys = generateKeyPair();

        return new TLAuthzTokenClient(
                () -> keys.getPublic(),
                generateToken(keys.getPrivate()),
                builder.getLogger()
        );
    }

    private KeyPair generateKeyPair() {
         return Keys.keyPairFor(SignatureAlgorithm.RS256);
    }

    private String generateToken(PrivateKey privateKey) {
        // TODO: Generate JWT claims from localConfig
        return Jwts.builder()
                .setExpiration(DateTime.now().plusHours(1).toDate())
                .setIssuedAt(DateTime.now().toDate())
                .signWith(privateKey, SignatureAlgorithm.RS256)
                .claim(TLAuthzTokenClient.USER, Map.of(TLAuthzTokenClient.USER_ID, UUID.randomUUID()))
                .claim(TLAuthzTokenClient.COMPANIES, List.of(getRandomCompany(), getRandomCompany()))
                .compact();
    }
}
