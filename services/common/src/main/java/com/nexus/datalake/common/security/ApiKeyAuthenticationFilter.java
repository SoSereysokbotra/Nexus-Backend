package com.nexus.datalake.common.security;

import java.io.IOException;
import java.util.List;
import java.util.Optional;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import tools.jackson.databind.ObjectMapper;

import org.springframework.http.HttpHeaders;
import org.springframework.security.authentication.AuthenticationTrustResolver;
import org.springframework.security.authentication.AuthenticationTrustResolverImpl;
import org.springframework.security.authentication.BadCredentialsException;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.security.core.context.SecurityContext;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.security.web.AuthenticationEntryPoint;
import org.springframework.security.web.authentication.WebAuthenticationDetailsSource;
import org.springframework.util.StringUtils;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Authenticates requests that carry an {@code Authorization: ApiKey <key>} or an
 * {@code X-API-Key: <key>} header and
 * publishes the matching {@link ApiKeyRole} as a Spring Security authority.
 *
 * <p>The filter only authenticates. Which endpoint requires which role belongs to the
 * service's {@code SecurityFilterChain}, so public endpoints (for example health checks)
 * can pass through without a key. A presented but invalid key is rejected immediately
 * with {@code 401}.
 *
 * <p>Register it before Spring Security's anonymous filter, for example:
 *
 * <pre>
 * http.addFilterBefore(new ApiKeyAuthenticationFilter(properties, objectMapper),
 *         AnonymousAuthenticationFilter.class);
 * </pre>
 *
 * <p>An anonymous authentication already in the context is not treated as authenticated,
 * so a key is still honoured if the filter ends up after the anonymous filter.
 */
public class ApiKeyAuthenticationFilter extends OncePerRequestFilter {

    public static final String SCHEME = "ApiKey";

    /** The header the Data API contract names ({@code contracts/data-api/data-api-v1.yaml}). */
    public static final String API_KEY_HEADER = "X-API-Key";

    private static final AuthenticationTrustResolver TRUST_RESOLVER = new AuthenticationTrustResolverImpl();

    private final ApiKeyProperties properties;

    private final AuthenticationEntryPoint authenticationEntryPoint;

    public ApiKeyAuthenticationFilter(ApiKeyProperties properties, ObjectMapper objectMapper) {
        this(properties, new ApiKeyAuthenticationEntryPoint(objectMapper));
    }

    public ApiKeyAuthenticationFilter(ApiKeyProperties properties,
            AuthenticationEntryPoint authenticationEntryPoint) {
        this.properties = properties;
        this.authenticationEntryPoint = authenticationEntryPoint;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain filterChain)
            throws ServletException, IOException {
        Authentication existing = SecurityContextHolder.getContext().getAuthentication();
        if (existing != null && !TRUST_RESOLVER.isAnonymous(existing)) {
            filterChain.doFilter(request, response);
            return;
        }

        String header = request.getHeader(HttpHeaders.AUTHORIZATION);
        String apiKeyHeader = request.getHeader(API_KEY_HEADER);
        if (!StringUtils.hasText(header) && !StringUtils.hasText(apiKeyHeader)) {
            filterChain.doFilter(request, response);
            return;
        }

        String key;
        if (StringUtils.hasText(header)) {
            String[] parts = header.trim().split("\\s+", 2);
            if (parts.length != 2 || !SCHEME.equalsIgnoreCase(parts[0])) {
                reject(request, response, "Malformed API key");
                return;
            }
            key = parts[1];
        }
        else {
            key = apiKeyHeader.trim();
        }

        Optional<ApiKeyRole> role = this.properties.roleFor(key);
        if (role.isEmpty()) {
            reject(request, response, "Unknown API key");
            return;
        }

        UsernamePasswordAuthenticationToken authentication = UsernamePasswordAuthenticationToken.authenticated(
                role.get(), null, List.of(new SimpleGrantedAuthority(role.get().authority())));
        authentication.setDetails(new WebAuthenticationDetailsSource().buildDetails(request));

        SecurityContext context = SecurityContextHolder.createEmptyContext();
        context.setAuthentication(authentication);
        SecurityContextHolder.setContext(context);
        try {
            filterChain.doFilter(request, response);
        }
        finally {
            SecurityContextHolder.clearContext();
        }
    }

    private void reject(HttpServletRequest request, HttpServletResponse response, String reason)
            throws IOException, ServletException {
        this.authenticationEntryPoint.commence(request, response, new BadCredentialsException(reason));
    }
}
