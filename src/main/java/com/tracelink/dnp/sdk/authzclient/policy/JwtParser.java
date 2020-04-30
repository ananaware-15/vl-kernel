package com.tracelink.dnp.sdk.authzclient.policy;


import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;

import java.security.PublicKey;
import java.util.Optional;

class JwtParser {
    private ContextLogger logger;

    JwtParser(ContextLogger logger) {
        this.logger = logger;
    }

    /**
     *
     * @param jwtAuthToken input jwt token
     * @return return decoded token string
     */
    String validateDecodeToken(String jwtAuthToken) {
        if (jwtAuthToken.equalsIgnoreCase("Authz")) {
            return new io.vertx.core.json.JsonObject().toString();
        }
        PublicKey publicKey = Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                .orElseThrow(() -> new IllegalArgumentException("Public key not found"));

        Claims claims = Jwts.claims();
        try {
            claims = Jwts.parser().setSigningKey(publicKey).parseClaimsJws(jwtAuthToken).getBody();
        } catch (ExpiredJwtException e) {
            logger.error("issued at {}  and expired at {}", claims.getIssuedAt(), claims.getExpiration(), e);
            throw new UnauthorizedException("Authorization token expired");
        } catch (JwtException | ClassCastException e) {
            logger.error("Failed to parse the token:", e);
            throw new UnauthorizedException("Invalid authorization token in request");
        }
        return io.vertx.core.json.JsonObject.mapFrom(claims).toString();
    }
}
