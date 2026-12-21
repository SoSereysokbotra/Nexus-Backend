package com.nexus.datalake.customer.api;

import java.time.LocalDate;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Past;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import com.nexus.datalake.customer.service.NewCustomer;

/**
 * Body of {@code POST /v2/customers}. Same fields as v1, with strict email validation: the
 * address must match the CUS-002 rule. The error message does not repeat the email. Upper
 * case is accepted and stored as sent; Silver lower-cases it.
 */
public record CreateCustomerRequestV2(
        @NotBlank @Size(max = 100) String firstName,
        @NotBlank @Size(max = 100) String lastName,
        @NotBlank @Size(max = 255)
        @Pattern(regexp = CustomerEmailFormat.REGEX, message = "must be a valid email address") String email,
        @Size(max = 30) String phone,
        @Past LocalDate dateOfBirth,
        @Size(max = 255) String addressLine,
        @Size(max = 100) String city,
        @Pattern(regexp = "[A-Z]{2}", message = "must be an ISO 3166-1 alpha-2 code, e.g. US") String countryCode,
        @NotNull LocalDate registrationDate) {

    NewCustomer toNewCustomer() {
        return new NewCustomer(this.firstName, this.lastName, this.email, this.phone, this.dateOfBirth,
                this.addressLine, this.city, this.countryCode, this.registrationDate);
    }
}
