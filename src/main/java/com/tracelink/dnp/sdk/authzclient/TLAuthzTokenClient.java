package com.tracelink.dnp.sdk.authzclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import io.jsonwebtoken.JwtException;
import io.jsonwebtoken.Jwts;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.StringUtils;

import java.security.PublicKey;
import java.util.Optional;

/**
 * The Authorization Token Client.
 */
public class TLAuthzTokenClient {
    // TODO: Find out the claim name for NETWORK_NODE_ID.
    private static final String NETWORK_NODE_ID = "???";
    private ContextLogger defaultLogger;
    private JsonObject authzClaims;

    /**
     * Initializes the Authorization Token Client.
     * @param jwtAuthzToken - The raw Json Web Token.
     * @param logger - The context logger.
     */
    public TLAuthzTokenClient(String jwtAuthzToken, ContextLogger logger) {
        this.defaultLogger = logger;
        this.authzClaims = validateAndDecodeToken(jwtAuthzToken);
    }

    /**
     * Returns the Network Node Id from the AuthZ Token claims.
     * @return the Network Node Id.
     */
    public String getNetworkNodeId() {
        if (!this.authzClaims.containsKey(NETWORK_NODE_ID)) {
            // TODO: Should we return empty or throw an exception?
            return StringUtils.EMPTY;
        }
        return this.authzClaims.getString(NETWORK_NODE_ID);
    }

    private JsonObject validateAndDecodeToken(String jwtAuthzToken) {
        if (jwtAuthzToken.equalsIgnoreCase("Authz")) {
            return new JsonObject();
        }
        // TODO: Copy pasta! Is IllegalArgumentException exposed to Event Requests?
        //  If so, we might want to throw Public key not found but an internal exception?
        PublicKey publicKey = Optional.ofNullable(VaultKeyLoader.getInstance().getPublicKey())
                .orElseThrow(() -> new IllegalArgumentException("Public key not found"));

        Claims claims = Jwts.claims();
        try {
            claims = Jwts.parser().setSigningKey(publicKey).parseClaimsJws(jwtAuthzToken).getBody();
        } catch (ExpiredJwtException e) {
            defaultLogger.error("issued at " + claims.getIssuedAt() + "expiry time: " + claims.getExpiration(), e);
            throw new UnauthorizedException("Authorization token expired");
        } catch (JwtException | ClassCastException e) {
            defaultLogger.error("Failed to parse the token: ", e);
            throw new UnauthorizedException("Invalid Authz Token in request");
        }
        return JsonObject.mapFrom(claims);
    }
}
