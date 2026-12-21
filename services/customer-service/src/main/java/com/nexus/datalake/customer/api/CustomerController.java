package com.nexus.datalake.customer.api;

import java.net.URI;

import jakarta.validation.Valid;

import com.nexus.datalake.customer.domain.Customer;
import com.nexus.datalake.customer.service.CustomerService;
import io.swagger.v3.oas.annotations.Operation;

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
 * Customer API v1 (spec §4.7). Every endpoint requires the {@code simulator} API key.
 * Errors are RFC 9457 problem+json (common's {@code ApiExceptionHandler}).
 */
@RestController
@RequestMapping("/v1/customers")
public class CustomerController {

    private final CustomerService service;

    public CustomerController(CustomerService service) {
        this.service = service;
    }

    @PostMapping
    @Operation(deprecated = true)
    public ResponseEntity<CustomerResponse> create(@Valid @RequestBody CreateCustomerRequest request) {
        Customer customer = this.service.create(request.toNewCustomer());
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{id}")
                .buildAndExpand(customer.getCustomerId())
                .toUri();
        return ResponseEntity.created(location).body(CustomerResponse.from(customer));
    }

    @GetMapping("/{customerId}")
    @Operation(deprecated = true)
    public CustomerResponse get(@PathVariable long customerId) {
        return CustomerResponse.from(this.service.get(customerId));
    }

    @PatchMapping("/{customerId}")
    @Operation(deprecated = true)
    public CustomerResponse update(@PathVariable long customerId,
            @Valid @RequestBody UpdateCustomerRequest request) {
        return CustomerResponse.from(this.service.update(customerId, request.toChanges()));
    }

    @DeleteMapping("/{customerId}")
    @Operation(deprecated = true)
    public ResponseEntity<Void> delete(@PathVariable long customerId) {
        this.service.delete(customerId);
        return ResponseEntity.noContent().build();
    }
}
