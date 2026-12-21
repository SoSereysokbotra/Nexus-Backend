package com.nexus.datalake.customer.api;

import java.net.URI;

import jakarta.validation.Valid;

import com.nexus.datalake.customer.domain.Customer;
import com.nexus.datalake.customer.service.CustomerService;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PatchMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

/**
 * Customer API v2 (spec §4.2, §4.7, §11). Same endpoints, fields, roles and service calls as
 * v1; the only difference is strict email validation on create and on patch when email is
 * present. Every endpoint requires the {@code simulator} API key. Errors are RFC 9457
 * problem+json (common's {@code ApiExceptionHandler}).
 */
@RestController
@RequestMapping("/v2/customers")
public class CustomerV2Controller {

    private final CustomerService service;

    public CustomerV2Controller(CustomerService service) {
        this.service = service;
    }

    @PostMapping
    public ResponseEntity<CustomerResponse> create(@Valid @RequestBody CreateCustomerRequestV2 request) {
        Customer customer = this.service.create(request.toNewCustomer());
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}")
                .buildAndExpand(customer.getCustomerId())
                .toUri();
        return ResponseEntity.created(location).body(CustomerResponse.from(customer));
    }

    @GetMapping("/{customerId}")
    public CustomerResponse get(@PathVariable long customerId) {
        return CustomerResponse.from(this.service.get(customerId));
    }

    @PatchMapping("/{customerId}")
    public CustomerResponse update(@PathVariable long customerId,
            @Valid @RequestBody UpdateCustomerRequestV2 request) {
        return CustomerResponse.from(this.service.update(customerId, request.toChanges()));
    }

    @DeleteMapping("/{customerId}")
    public ResponseEntity<Void> delete(@PathVariable long customerId) {
        this.service.delete(customerId);
        return ResponseEntity.noContent().build();
    }
}
