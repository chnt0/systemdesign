package com.system.design.systemdesign.gateway;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;

/**
 * API GATEWAY PATTERN: Single entry point for all API requests.
 *
 * Responsibilities handled here (cross-cutting concerns):
 *  1. Request/response logging
 *  2. Client authentication via X-Client-ID header
 *
 * In a production system this would be a separate service (e.g. Spring Cloud Gateway,
 * AWS API Gateway, Kong). Here it's implemented as a servlet filter for simplicity.
 *
 * Interview talking point: "The gateway decouples clients from backend topology.
 * You can add rate limiting, auth, SSL termination, and routing here without
 * touching any business logic."
 */
@Component
public class GatewayFilter extends OncePerRequestFilter {

    private static final Logger log = LoggerFactory.getLogger(GatewayFilter.class);

    @Override
    protected void doFilterInternal(HttpServletRequest request,
                                    HttpServletResponse response,
                                    FilterChain filterChain) throws ServletException, IOException {

        String uri = request.getRequestURI();
        String method = request.getMethod();
        String clientId = request.getHeader("X-Client-ID");

        log.info("[API-GATEWAY] → {} {} | X-Client-ID: {}", method, uri, clientId);

        // Admin endpoints bypass client authentication (internal tooling)
        if (uri.startsWith("/admin")) {
            filterChain.doFilter(request, response);
            return;
        }

        if (clientId == null || clientId.isBlank()) {
            log.warn("[API-GATEWAY] Rejected request — missing X-Client-ID header. URI: {}", uri);
            response.sendError(HttpServletResponse.SC_BAD_REQUEST, "Missing required header: X-Client-ID");
            return;
        }

        filterChain.doFilter(request, response);
        log.info("[API-GATEWAY] ← {} {} | Response status: {}", method, uri, response.getStatus());
    }
}
