package com.nexus.datalake.common.chaos;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import jakarta.servlet.FilterChain;

import tools.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.AutoConfigurations;
import org.springframework.boot.test.context.runner.WebApplicationContextRunner;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.mock.web.MockFilterChain;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

class ChaosAutoConfigurationTest {

    private final WebApplicationContextRunner runner = new WebApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(ChaosAutoConfiguration.class))
            .withBean(ObjectMapper.class, ObjectMapper::new);

    @Test
    void chaosProfileIsOffByDefault() {
        this.runner.run(context -> {
            assertThat(context).doesNotHaveBean(ChaosState.class);
            assertThat(context).doesNotHaveBean(ChaosController.class);
            assertThat(context).doesNotHaveBean(ChaosFilter.class);
        });
    }

    @Test
    @SuppressWarnings("unchecked")
    void chaosProfileRegistersStateControllerAndFilter() {
        this.runner.withInitializer(context -> context.getEnvironment().setActiveProfiles("chaos")).run(context -> {
            assertThat(context).hasSingleBean(ChaosState.class);
            assertThat(context).hasSingleBean(ChaosController.class);
            FilterRegistrationBean<ChaosFilter> registration = context.getBean(FilterRegistrationBean.class);
            assertThat(registration.getFilter()).isInstanceOf(ChaosFilter.class);
            assertThat(registration.getOrder()).isEqualTo(ChaosAutoConfiguration.CHAOS_FILTER_ORDER);
        });
    }

    @Test
    void boundedLatencyDelaysTheRequestAndLetsItThrough() throws Exception {
        ChaosState state = new ChaosState();
        state.set(new ChaosConfig(60, 0.0, false));
        ChaosFilter filter = new ChaosFilter(state, new ObjectMapper());
        MockHttpServletRequest request = new MockHttpServletRequest("GET", "/v1/claims");
        MockHttpServletResponse response = new MockHttpServletResponse();
        MockFilterChain chain = new MockFilterChain();

        long started = System.nanoTime();
        filter.doFilter(request, response, chain);
        long elapsedMs = (System.nanoTime() - started) / 1_000_000;

        assertThat(elapsedMs).isGreaterThanOrEqualTo(50);
        assertThat(chain.getRequest()).isSameAs(request);
        assertThat(response.getStatus()).isEqualTo(200);
    }

    @Test
    void outageRefusesBusinessRequestsButNotControlOrActuator() throws Exception {
        ChaosState state = new ChaosState();
        state.set(new ChaosConfig(0, 0.0, true));
        ChaosFilter filter = new ChaosFilter(state, new ObjectMapper());

        MockHttpServletResponse refused = new MockHttpServletResponse();
        MockFilterChain refusedChain = new MockFilterChain();
        filter.doFilter(new MockHttpServletRequest("GET", "/v1/claims"), refused, refusedChain);

        assertThat(refused.getStatus()).isEqualTo(503);
        assertThat(refused.getHeader("Retry-After")).isEqualTo("1");
        assertThat(refused.getContentType()).isEqualTo("application/problem+json");
        assertThat(refused.getContentAsString()).contains("Simulated outage");
        assertThat(refusedChain.getRequest()).isNull();

        MockFilterChain controlChain = new MockFilterChain();
        filter.doFilter(new MockHttpServletRequest("GET", "/chaos"), new MockHttpServletResponse(), controlChain);
        assertThat(controlChain.getRequest()).isNotNull();

        MockFilterChain actuatorChain = new MockFilterChain();
        filter.doFilter(
                new MockHttpServletRequest("GET", "/actuator/health"), new MockHttpServletResponse(), actuatorChain);
        assertThat(actuatorChain.getRequest()).isNotNull();
    }

    @Test
    void errorRateRefusesEveryRequestAtOneAndNoneAtZero() throws Exception {
        ChaosState state = new ChaosState();
        ChaosFilter filter = new ChaosFilter(state, new ObjectMapper());

        state.set(new ChaosConfig(0, 1.0, false));
        MockHttpServletResponse refused = new MockHttpServletResponse();
        filter.doFilter(new MockHttpServletRequest("GET", "/v1/claims"), refused, new MockFilterChain());
        assertThat(refused.getStatus()).isEqualTo(503);
        assertThat(refused.getContentAsString()).contains("Simulated fault");

        state.set(new ChaosConfig(0, 0.0, false));
        MockFilterChain chain = new MockFilterChain();
        filter.doFilter(new MockHttpServletRequest("GET", "/v1/claims"), new MockHttpServletResponse(), chain);
        assertThat(chain.getRequest()).isNotNull();
    }

    @Test
    void controllerReadsUpdatesAndResetsTheState() {
        ChaosState state = new ChaosState();
        ChaosController controller = new ChaosController(state);

        assertThat(controller.status()).isEqualTo(ChaosConfig.OFF);
        ChaosConfig set = new ChaosConfig(250, 0.5, false);
        assertThat(controller.update(set)).isEqualTo(set);
        assertThat(controller.status()).isEqualTo(set);
        assertThat(controller.reset()).isEqualTo(ChaosConfig.OFF);
    }

    @Test
    void configRejectsOutOfRangeValues() {
        assertThatThrownBy(() -> new ChaosConfig(-1, 0.0, false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChaosConfig(ChaosConfig.MAX_LATENCY_MS + 1, 0.0, false))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChaosConfig(0, 1.1, false)).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new ChaosConfig(0, Double.NaN, false)).isInstanceOf(IllegalArgumentException.class);
    }
}
