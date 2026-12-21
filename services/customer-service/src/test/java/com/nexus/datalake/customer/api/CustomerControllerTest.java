package com.nexus.datalake.customer.api;

import java.time.LocalDate;
import java.util.List;

import com.nexus.datalake.common.autoconfigure.NexusCommonAutoConfiguration;
import com.nexus.datalake.customer.config.ApiDeprecationConfig;
import com.nexus.datalake.customer.config.SecurityConfig;
import com.nexus.datalake.customer.domain.Customer;
import com.nexus.datalake.customer.service.CustomerChanges;
import com.nexus.datalake.customer.service.CustomerNotFoundException;
import com.nexus.datalake.customer.service.CustomerService;
import com.nexus.datalake.customer.service.NewCustomer;
import org.junit.jupiter.api.Test;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultMatcher;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.patch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(controllers = { CustomerController.class, CustomerV2Controller.class }, properties = {
        "nexus.security.api-keys.simulator=" + CustomerControllerTest.SIMULATOR_KEY,
        "nexus.security.api-keys.extractor=" + CustomerControllerTest.EXTRACTOR_KEY })
@Import({ SecurityConfig.class, ApiDeprecationConfig.class })
@ImportAutoConfiguration(NexusCommonAutoConfiguration.class)
class CustomerControllerTest {

    static final String SIMULATOR_KEY = "test-simulator-key";

    static final String EXTRACTOR_KEY = "test-extractor-key";

    private static final String VALID_CREATE = """
            {"firstName": "Ada", "lastName": "Lovelace", "email": "ada@example.com",
             "countryCode": "GB", "registrationDate": "2026-12-01"}""";

    @Autowired
    private MockMvc mockMvc;

    @MockitoBean
    private CustomerService service;

    // ---- security ----

    @Test
    void requestWithoutKeyIs401() throws Exception {
        this.mockMvc.perform(post("/v1/customers").contentType(MediaType.APPLICATION_JSON).content(VALID_CREATE))
                .andExpect(status().isUnauthorized())
                .andExpect(header().string(HttpHeaders.WWW_AUTHENTICATE, "ApiKey"));
        verifyNoInteractions(this.service);
    }

    @Test
    void unknownKeyIs401() throws Exception {
        this.mockMvc.perform(withKey(post("/v1/customers"), "wrong-key").content(VALID_CREATE))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void extractorKeyCannotUseCustomerApi() throws Exception {
        this.mockMvc.perform(withKey(post("/v1/customers"), EXTRACTOR_KEY).content(VALID_CREATE))
                .andExpect(status().isForbidden());
        verifyNoInteractions(this.service);
    }

    @Test
    void v2RequestWithoutKeyIs401() throws Exception {
        this.mockMvc.perform(post("/v2/customers").contentType(MediaType.APPLICATION_JSON).content(VALID_CREATE))
                .andExpect(status().isUnauthorized());
    }

    @Test
    void v2WithExtractorKeyIs403() throws Exception {
        this.mockMvc.perform(withKey(post("/v2/customers"), EXTRACTOR_KEY).content(VALID_CREATE))
                .andExpect(status().isForbidden());
        verifyNoInteractions(this.service);
    }

    // ---- create (v1) ----

    @Test
    void createReturns201WithLocation() throws Exception {
        when(this.service.create(any(NewCustomer.class))).thenReturn(customer());

        this.mockMvc.perform(withKey(post("/v1/customers"), SIMULATOR_KEY).content(VALID_CREATE))
                .andExpect(status().isCreated())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost/v1/customers/7"))
                .andExpect(jsonPath("$.firstName").value("Ada"))
                .andExpect(jsonPath("$.registrationDate").value("2026-12-01"));
    }

    @Test
    void createAcceptsAMalformedEmailInV1() throws Exception {
        when(this.service.create(any(NewCustomer.class))).thenReturn(customer());

        this.mockMvc.perform(withKey(post("/v1/customers"), SIMULATOR_KEY).content("""
                {"firstName": "Ada", "lastName": "Lovelace", "email": "not-an-email",
                 "registrationDate": "2026-12-01"}"""))
                .andExpect(status().isCreated());
    }

    @Test
    void createRejectsMissingRequiredFieldsWithFieldErrors() throws Exception {
        this.mockMvc.perform(withKey(post("/v1/customers"), SIMULATOR_KEY).content("""
                {"firstName": " ", "email": "", "countryCode": "usa"}"""))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.title").value("Invalid request"))
                .andExpect(jsonPath("$.errors.firstName").exists())
                .andExpect(jsonPath("$.errors.lastName").exists())
                .andExpect(jsonPath("$.errors.email").exists())
                .andExpect(jsonPath("$.errors.countryCode").exists())
                .andExpect(jsonPath("$.errors.registrationDate").exists());
        verifyNoInteractions(this.service);
    }

    // ---- create (v2) ----

    @Test
    void v2CreateAcceptsAValidEmailAndKeepsItsCase() throws Exception {
        when(this.service.create(any(NewCustomer.class))).thenReturn(customer());

        this.mockMvc.perform(withKey(post("/v2/customers"), SIMULATOR_KEY).content("""
                {"firstName": "Ada", "lastName": "Lovelace", "email": "Ada.Lovelace@Example.COM",
                 "countryCode": "GB", "registrationDate": "2026-12-01"}"""))
                .andExpect(status().isCreated())
                .andExpect(header().string(HttpHeaders.LOCATION, "http://localhost/v2/customers/7"));
        verify(this.service).create(new NewCustomer("Ada", "Lovelace", "Ada.Lovelace@Example.COM", null, null,
                null, null, "GB", LocalDate.of(2026, 12, 1)));
    }

    @Test
    void v2CreateRejectsBadEmailsWithoutEchoingTheEmail() throws Exception {
        for (String email : List.of("not-an-email", "a@b", "a b@example.com", " a@example.com",
                "a@example.com ", "a@@example.com", "a@b@c.com")) {
            String body = """
                    {"firstName": "Ada", "lastName": "Lovelace", "email": "%s",
                     "registrationDate": "2026-12-01"}""".formatted(email);
            var result = this.mockMvc.perform(withKey(post("/v2/customers"), SIMULATOR_KEY).content(body))
                    .andExpect(status().isBadRequest())
                    .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                    .andExpect(jsonPath("$.title").value("Invalid request"))
                    .andExpect(jsonPath("$.errors.email").value("must be a valid email address"))
                    .andReturn();
            assertThat(result.getResponse().getContentAsString()).as(email).doesNotContain(email);
        }
        verifyNoInteractions(this.service);
    }

    // ---- read, update, delete (v1) ----

    @Test
    void unknownCustomerIs404ProblemDetail() throws Exception {
        when(this.service.get(42L)).thenThrow(new CustomerNotFoundException(42L));

        this.mockMvc.perform(withKey(get("/v1/customers/42"), SIMULATOR_KEY))
                .andExpect(status().isNotFound())
                .andExpect(jsonPath("$.title").value("Customer not found"))
                .andExpect(jsonPath("$.detail").value("Customer 42 does not exist"));
    }

    @Test
    void patchRejectsBlankingARequiredField() throws Exception {
        this.mockMvc.perform(withKey(patch("/v1/customers/7"), SIMULATOR_KEY).content("""
                {"lastName": "   "}"""))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.errors.lastName").exists());
        verifyNoInteractions(this.service);
    }

    @Test
    void patchPassesOnlyTheGivenFields() throws Exception {
        when(this.service.update(eq(7L), any(CustomerChanges.class))).thenReturn(customer());

        this.mockMvc.perform(withKey(patch("/v1/customers/7"), SIMULATOR_KEY).content("""
                {"city": "Paris"}"""))
                .andExpect(status().isOk());
        verify(this.service).update(7L,
                new CustomerChanges(null, null, null, null, null, null, "Paris", null));
    }

    @Test
    void deleteReturns204AndUnknownIdIs404() throws Exception {
        this.mockMvc.perform(withKey(delete("/v1/customers/7"), SIMULATOR_KEY))
                .andExpect(status().isNoContent());

        doThrow(new CustomerNotFoundException(8L)).when(this.service).delete(8L);
        this.mockMvc.perform(withKey(delete("/v1/customers/8"), SIMULATOR_KEY))
                .andExpect(status().isNotFound());
    }

    // ---- update (v2) ----

    @Test
    void v2PatchRejectsABadEmailWhenPresent() throws Exception {
        this.mockMvc.perform(withKey(patch("/v2/customers/7"), SIMULATOR_KEY).content("""
                {"email": "not-an-email"}"""))
                .andExpect(status().isBadRequest())
                .andExpect(content().contentTypeCompatibleWith(MediaType.APPLICATION_PROBLEM_JSON))
                .andExpect(jsonPath("$.errors.email").value("must be a valid email address"));
        verifyNoInteractions(this.service);
    }

    @Test
    void v2PatchAcceptsAValidEmailAndKeepsItsCase() throws Exception {
        when(this.service.update(eq(7L), any(CustomerChanges.class))).thenReturn(customer());

        this.mockMvc.perform(withKey(patch("/v2/customers/7"), SIMULATOR_KEY).content("""
                {"email": "ADA@Example.com"}"""))
                .andExpect(status().isOk());
        verify(this.service).update(7L,
                new CustomerChanges(null, null, "ADA@Example.com", null, null, null, null, null));
    }

    @Test
    void v2PatchWithoutEmailChangesOnlyTheOtherFields() throws Exception {
        when(this.service.update(eq(7L), any(CustomerChanges.class))).thenReturn(customer());

        this.mockMvc.perform(withKey(patch("/v2/customers/7"), SIMULATOR_KEY).content("""
                {"city": "Paris"}"""))
                .andExpect(status().isOk());
        verify(this.service).update(7L,
                new CustomerChanges(null, null, null, null, null, null, "Paris", null));
    }

    // ---- v1 deprecation headers ----

    @Test
    void v1ControllerResponsesCarryTheDeprecationHeaders() throws Exception {
        when(this.service.create(any(NewCustomer.class))).thenReturn(customer());
        this.mockMvc.perform(withKey(post("/v1/customers"), SIMULATOR_KEY).content(VALID_CREATE))
                .andExpect(status().isCreated())
                .andExpect(deprecatedHeaders("</v2/customers>"));

        this.mockMvc.perform(withKey(post("/v1/customers"), SIMULATOR_KEY).content("""
                {"firstName": " ", "email": ""}"""))
                .andExpect(status().isBadRequest())
                .andExpect(deprecatedHeaders("</v2/customers>"));

        when(this.service.get(42L)).thenThrow(new CustomerNotFoundException(42L));
        this.mockMvc.perform(withKey(get("/v1/customers/42"), SIMULATOR_KEY))
                .andExpect(status().isNotFound())
                .andExpect(deprecatedHeaders("</v2/customers/42>"));

        this.mockMvc.perform(withKey(delete("/v1/customers/7"), SIMULATOR_KEY))
                .andExpect(status().isNoContent())
                .andExpect(deprecatedHeaders("</v2/customers/7>"));
    }

    @Test
    void v1ResponseWithoutKeyAlsoCarriesTheDeprecationHeaders() throws Exception {
        this.mockMvc.perform(post("/v1/customers").contentType(MediaType.APPLICATION_JSON).content(VALID_CREATE))
                .andExpect(status().isUnauthorized())
                .andExpect(deprecatedHeaders("</v2/customers>"));
    }

    @Test
    void v2ResponsesHaveNoDeprecationHeaders() throws Exception {
        when(this.service.create(any(NewCustomer.class))).thenReturn(customer());

        this.mockMvc.perform(withKey(post("/v2/customers"), SIMULATOR_KEY).content(VALID_CREATE))
                .andExpect(status().isCreated())
                .andExpect(noDeprecatedHeaders());
    }

    private static MockHttpServletRequestBuilder withKey(MockHttpServletRequestBuilder request, String key) {
        return request.header(HttpHeaders.AUTHORIZATION, "ApiKey " + key).contentType(MediaType.APPLICATION_JSON);
    }

    private static ResultMatcher deprecatedHeaders(String link) {
        return result -> {
            header().string("Deprecation", "@1797811200").match(result);
            header().string("Sunset", "Wed, 30 Jun 2027 00:00:00 GMT").match(result);
            header().string(HttpHeaders.LINK, link + "; rel=\"successor-version\"").match(result);
        };
    }

    private static ResultMatcher noDeprecatedHeaders() {
        return result -> {
            assertThat(result.getResponse().getHeader("Deprecation")).isNull();
            assertThat(result.getResponse().getHeader("Sunset")).isNull();
            assertThat(result.getResponse().getHeader(HttpHeaders.LINK)).isNull();
        };
    }

    private static Customer customer() {
        Customer customer = new Customer("Ada", "Lovelace", "ada@example.com", LocalDate.of(2026, 12, 1));
        ReflectionTestUtils.setField(customer, "customerId", 7L);   // as if persisted
        return customer;
    }
}
