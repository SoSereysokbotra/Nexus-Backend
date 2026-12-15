package com.nexus.datalake.claims.config;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;

import com.nexus.datalake.claims.service.ExtractionRateLimiter;
import com.nexus.datalake.common.security.ApiKeyAuthenticationFilter;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import tools.jackson.databind.ObjectMapper;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.HandlerInterceptor;

/**
 * Applies the extraction API's rate limit (spec §4.5): 10 requests per second per API key, and
 * {@code 429} with a {@code Retry-After} header beyond that.
 *
 * <p>It runs inside Spring MVC, so authentication happens first: a request without a valid key
 * is rejected by the security filter chain and never reaches the limiter. The bucket is keyed
 * by the presented key, not by client address, so two extractors do not slow each other down.
 */
@Component
public class RateLimitInterceptor implements HandlerInterceptor {

    private final ExtractionRateLimiter limiter;

    private final ObjectMapper objectMapper;

    public RateLimitInterceptor(ExtractionRateLimiter limiter, ObjectMapper objectMapper) {
        this.limiter = limiter;
        this.objectMapper = objectMapper;
    }

    @Override
    public boolean preHandle(HttpServletRequest request, HttpServletResponse response, Object handler)
            throws IOException {
        if (!HttpMethod.GET.matches(request.getMethod())) {
            return true; // writes share the path but not the limit
        }
        String key = bucketKey(request.getHeader(HttpHeaders.AUTHORIZATION));
        Duration wait = this.limiter.acquire(key);
        if (wait.isZero()) {
            return true;
        }
        long seconds = Math.max(1L, (wait.toMillis() + 999L) / 1000L);
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.TOO_MANY_REQUESTS,
                "The extraction API allows a limited number of requests per second; retry after " + seconds
                        + " s.");
        problem.setTitle("Too many requests");
        problem.setInstance(URI.create(request.getRequestURI()));
        response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
        response.setHeader(HttpHeaders.RETRY_AFTER, Long.toString(seconds));
        response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
        this.objectMapper.writeValue(response.getOutputStream(), problem);
        return false;
    }

    private static String bucketKey(String authorizationHeader) {
        if (authorizationHeader == null) {
            return "null";
        }
        String[] parts = authorizationHeader.trim().split("\\s+", 2);
        if (parts.length == 2 && ApiKeyAuthenticationFilter.SCHEME.equalsIgnoreCase(parts[0])) {
            return parts[1];
        }
        return authorizationHeader.trim();
    }
}
