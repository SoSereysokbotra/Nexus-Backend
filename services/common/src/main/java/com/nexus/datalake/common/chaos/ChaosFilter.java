package com.nexus.datalake.common.chaos;

import java.io.IOException;
import java.net.URI;
import java.util.concurrent.ThreadLocalRandom;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import tools.jackson.databind.ObjectMapper;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Applies the {@code chaos} profile fault to business requests (spec §4.7):
 * a bounded delay, a {@code 503} at a set rate, or a full simulated outage.
 *
 * <p>The control endpoint ({@code /chaos}), the actuator endpoints (health and Prometheus,
 * so the service stays observable) and {@code /error} are never faulted.
 */
public class ChaosFilter extends OncePerRequestFilter {

    private final ChaosState state;

    private final ObjectMapper objectMapper;

    public ChaosFilter(ChaosState state, ObjectMapper objectMapper) {
        this.state = state;
        this.objectMapper = objectMapper;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return path.startsWith("/chaos") || path.startsWith("/actuator") || "/error".equals(path);
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        ChaosConfig config = this.state.get();
        if (config.latencyMs() > 0) {
            try {
                Thread.sleep(config.latencyMs());
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
        boolean refuse = config.outage()
                || (config.errorRate() > 0.0 && ThreadLocalRandom.current().nextDouble() < config.errorRate());
        if (refuse) {
            ProblemDetail problem = ProblemDetail.forStatusAndDetail(HttpStatus.SERVICE_UNAVAILABLE,
                    config.outage() ? "Simulated outage (chaos profile)" : "Simulated fault (chaos profile)");
            problem.setTitle("Service unavailable");
            problem.setInstance(URI.create(request.getRequestURI()));
            response.setStatus(HttpStatus.SERVICE_UNAVAILABLE.value());
            response.setHeader(HttpHeaders.RETRY_AFTER, "1");
            response.setContentType(MediaType.APPLICATION_PROBLEM_JSON_VALUE);
            this.objectMapper.writeValue(response.getOutputStream(), problem);
            return;
        }
        chain.doFilter(request, response);
    }
}
