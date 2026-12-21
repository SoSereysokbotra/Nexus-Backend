package com.nexus.datalake.customer.config;

import java.time.LocalDate;

import org.junit.jupiter.api.Test;

import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import static org.assertj.core.api.Assertions.assertThat;

class DeprecationHeadersFilterTest {

    private final DeprecationHeadersFilter filter = new DeprecationHeadersFilter(new ApiDeprecationProperties(null, null));

    @Test
    void defaultDatesAreUsedWhenNotConfigured() {
        ApiDeprecationProperties properties = new ApiDeprecationProperties(null, null);
        assertThat(properties.deprecatedDate()).isEqualTo(LocalDate.of(2026, 12, 21));
        assertThat(properties.sunsetDate()).isEqualTo(LocalDate.of(2027, 6, 30));
    }

    @Test
    void headerValuesFollowTheRfcFormats() {
        assertThat(DeprecationHeadersFilter.deprecationValue(LocalDate.of(2026, 12, 21))).isEqualTo("@1797811200");
        assertThat(DeprecationHeadersFilter.sunsetValue(LocalDate.of(2026, 12, 21)))
                .isEqualTo("Mon, 21 Dec 2026 00:00:00 GMT");
        // HTTP-date needs a two-digit day: RFC_1123_DATE_TIME would write "1 Jul".
        assertThat(DeprecationHeadersFilter.sunsetValue(LocalDate.of(2027, 7, 1)))
                .isEqualTo("Thu, 01 Jul 2027 00:00:00 GMT");
    }

    @Test
    void v1CustomerPathsGetTheThreeHeaders() throws Exception {
        MockHttpServletResponse response = new MockHttpServletResponse();
        this.filter.doFilter(new MockHttpServletRequest("GET", "/v1/customers/7"), response, new MockFilterChain());

        assertThat(response.getHeader("Deprecation")).isEqualTo("@1797811200");
        assertThat(response.getHeader("Sunset")).isEqualTo("Wed, 30 Jun 2027 00:00:00 GMT");
        assertThat(response.getHeader("Link")).isEqualTo("</v2/customers/7>; rel=\"successor-version\"");
    }

    @Test
    void otherPathsGetNoHeaders() throws Exception {
        for (String path : new String[] {"/v2/customers/7", "/v1/customersX", "/v1/policies", "/actuator/health"}) {
            MockHttpServletResponse response = new MockHttpServletResponse();
            this.filter.doFilter(new MockHttpServletRequest("GET", path), response, new MockFilterChain());

            assertThat(response.getHeader("Deprecation")).as(path).isNull();
            assertThat(response.getHeader("Sunset")).as(path).isNull();
            assertThat(response.getHeader("Link")).as(path).isNull();
        }
    }

    @Test
    void datesComeFromConfiguration() throws Exception {
        DeprecationHeadersFilter custom = new DeprecationHeadersFilter(
                new ApiDeprecationProperties(LocalDate.of(2026, 1, 2), LocalDate.of(2027, 7, 1)));
        MockHttpServletResponse response = new MockHttpServletResponse();
        custom.doFilter(new MockHttpServletRequest("GET", "/v1/customers"), response, new MockFilterChain());

        assertThat(response.getHeader("Deprecation")).isEqualTo("@1767312000");
        assertThat(response.getHeader("Sunset")).isEqualTo("Thu, 01 Jul 2027 00:00:00 GMT");
        assertThat(response.getHeader("Link")).isEqualTo("</v2/customers>; rel=\"successor-version\"");
    }
}
