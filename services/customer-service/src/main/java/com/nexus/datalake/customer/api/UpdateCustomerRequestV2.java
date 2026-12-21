package com.nexus.datalake.customer.api;

import java.time.LocalDate;

import jakarta.validation.constraints.Past;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import com.nexus.datalake.customer.service.CustomerChanges;

/**
 * Body of {@code PATCH /v2/customers/{id}}. Same fields as v1. A present email must match
 * the CUS-002 rule; an absent or null email leaves the stored value unchanged, so a
 * customer with a bad email can still be patched on other fields.
 */
public record UpdateCustomerRequestV2(
        @Size(min = 1, max = 100) @Pattern(regexp = ".*\\S.*", message = "must not be blank") String firstName,
        @Size(min = 1, max = 100) @Pattern(regexp = ".*\\S.*", message = "must not be blank") String lastName,
        @Size(min = 1, max = 255)
        @Pattern(regexp = CustomerEmailFormat.REGEX, message = "must be a valid email address") String email,
        @Size(max = 30) String phone,
        @Past LocalDate dateOfBirth,
        @Size(max = 255) String addressLine,
        @Size(max = 100) String city,
        @Pattern(regexp = "[A-Z]{2}", message = "must be an ISO 3166-1 alpha-2 code, e.g. US") String countryCode) {

    CustomerChanges toChanges() {
        return new CustomerChanges(this.firstName, this.lastName, this.email, this.phone, this.dateOfBirth,
                this.addressLine, this.city, this.countryCode);
    }
}
