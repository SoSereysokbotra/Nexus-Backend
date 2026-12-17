package com.nexus.datalake.dataapi.api;

import com.nexus.datalake.common.security.ApiKeyRole;
import com.nexus.datalake.dataapi.service.ClaimsService;
import com.nexus.datalake.dataapi.service.CustomerService;
import com.nexus.datalake.dataapi.service.DelinquencyService;
import com.nexus.datalake.dataapi.service.RevenueService;
import com.nexus.datalake.dataapi.view.ClaimsView;
import com.nexus.datalake.dataapi.view.CustomerView;
import com.nexus.datalake.dataapi.view.DelinquencyView;
import com.nexus.datalake.dataapi.view.RevenueView;

import org.jspecify.annotations.Nullable;

import org.springframework.http.ResponseEntity;
import org.springframework.security.core.Authentication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/** The business questions answered from Gold: Q1 to Q5 (spec §2.1, §7.6). */
@RestController
public class GoldController {

    private final RevenueService revenue;

    private final ClaimsService claims;

    private final DelinquencyService delinquency;

    private final CustomerService customers;

    public GoldController(RevenueService revenue, ClaimsService claims, DelinquencyService delinquency,
            CustomerService customers) {
        this.revenue = revenue;
        this.claims = claims;
        this.delinquency = delinquency;
        this.customers = customers;
    }

    @GetMapping("/v1/revenue/monthly")
    ResponseEntity<RevenueView> revenue(@RequestParam(required = false) @Nullable String from,
            @RequestParam(required = false) @Nullable String to,
            @RequestParam(required = false) @Nullable String policyType) {
        RevenueView answer = this.revenue.monthly(from, to, policyType);
        return Answers.ok(answer, answer.freshness());
    }

    @GetMapping("/v1/claims/analytics")
    ResponseEntity<ClaimsView> claims(@RequestParam(required = false) @Nullable String month,
            @RequestParam(required = false) @Nullable String policyType) {
        ClaimsView answer = this.claims.analytics(month, policyType);
        return Answers.ok(answer, answer.freshness());
    }

    @GetMapping("/v1/delinquency")
    ResponseEntity<DelinquencyView> delinquency(@RequestParam(required = false) @Nullable String asOf,
            @RequestParam(required = false) @Nullable String bucket,
            @RequestParam(required = false) @Nullable String policyType,
            @RequestParam(required = false) @Nullable String sort,
            @RequestParam(required = false) @Nullable Integer page,
            @RequestParam(required = false) @Nullable Integer pageSize) {
        DelinquencyView answer = this.delinquency.list(asOf, bucket, policyType, sort, page, pageSize);
        return Answers.ok(answer, answer.freshness());
    }

    @GetMapping("/v1/customers/{id}/360")
    ResponseEntity<CustomerView> customer360(@PathVariable long id, Authentication authentication) {
        CustomerView answer = this.customers.customer360(id, (ApiKeyRole) authentication.getPrincipal());
        return Answers.ok(answer, answer.freshness());
    }
}
