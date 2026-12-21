package com.nexus.datalake.customer.config;

import java.io.IOException;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Locale;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Adds the v1 deprecation headers to every response under {@code /v1/customers} and
 * {@code /v1/customers/**} (spec §11):
 *
 * <ul>
 * <li>{@code Deprecation}: RFC 9745 structured date, {@code @<unix seconds>} at 00:00 UTC</li>
 * <li>{@code Sunset}: RFC 8594 HTTP-date at 00:00 UTC, with a two-digit day</li>
 * <li>{@code Link}: the matching {@code /v2} path, {@code rel="successor-version"}</li>
 * </ul>
 *
 * <p>The headers are set before the rest of the chain runs, so error responses (400, 404,
 * 401, 403) also carry them. Other paths, and all {@code /v2} paths, get no headers. Nothing
 * is switched off at the sunset date.
 */
public class DeprecationHeadersFilter extends OncePerRequestFilter {

    static final String DEPRECATION = "Deprecation";

    static final String SUNSET = "Sunset";

    static final String LINK = "Link";

    private static final String V1_PREFIX = "/v1/customers";

    private static final String V2_PREFIX = "/v2/customers";

    /** RFC 8594 HTTP-date needs a two-digit day; RFC_1123_DATE_TIME writes "1 Jul". */
    private static final DateTimeFormatter HTTP_DATE = DateTimeFormatter
            .ofPattern("EEE, dd MMM yyyy HH:mm:ss 'GMT'", Locale.ENGLISH)
            .withZone(ZoneOffset.UTC);

    private final ApiDeprecationProperties properties;

    public DeprecationHeadersFilter(ApiDeprecationProperties properties) {
        this.properties = properties;
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String path = request.getRequestURI();
        if (isV1CustomerPath(path)) {
            response.setHeader(DEPRECATION, deprecationValue(this.properties.deprecatedDate()));
            response.setHeader(SUNSET, sunsetValue(this.properties.sunsetDate()));
            response.setHeader(LINK, "<" + successorPath(path) + ">; rel=\"successor-version\"");
        }
        chain.doFilter(request, response);
    }

    static boolean isV1CustomerPath(String path) {
        return path.equals(V1_PREFIX) || path.startsWith(V1_PREFIX + "/");
    }

    /** {@code /v1/customers/7} becomes {@code /v2/customers/7}. */
    static String successorPath(String path) {
        return V2_PREFIX + path.substring(V1_PREFIX.length());
    }

    /** RFC 9745 structured date: {@code @<unix seconds>} of 00:00 UTC on that date. */
    static String deprecationValue(LocalDate date) {
        return "@" + date.atStartOfDay(ZoneOffset.UTC).toEpochSecond();
    }

    /** RFC 8594 HTTP-date (IMF-fixdate) of 00:00 UTC on that date, with a two-digit day. */
    static String sunsetValue(LocalDate date) {
        return HTTP_DATE.format(date.atStartOfDay(ZoneOffset.UTC).toInstant());
    }
}
