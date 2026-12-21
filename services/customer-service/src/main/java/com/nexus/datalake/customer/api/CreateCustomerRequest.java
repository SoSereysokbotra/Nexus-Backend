package com.nexus.datalake.customer.api;

import java.time.LocalDate;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Past;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import com.nexus.datalake.customer.service.NewCustomer;

/**
 * Body of {@code POST /v1/customers}. Field limits mirror the column sizes in §4.2.
 *
 * <p>v1 gap (§4.2, deliberate): {@code email} must be non-blank, but its format is NOT
 * validated. Do not add {@code @Email} here; {@code /v2/customers} has the strict validation.
 */
public record CreateCustomerRequest(
        @NotBlank @Size(max = 100) String firstName,
        @NotBlank @Size(max = 100) String lastName,
        @NotBlank @Size(max = 255) String email,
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
