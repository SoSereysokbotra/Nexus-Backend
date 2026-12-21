package com.nexus.datalake.customer.api;

/**
 * The v2 email rule (spec §4.2, §11). It is the same pattern as data-quality rule CUS-002,
 * so an address that v2 accepts never fails CUS-002. Spaces are rejected; upper case is
 * accepted.
 */
public final class CustomerEmailFormat {

    public static final String REGEX = "^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$";

    private CustomerEmailFormat() {
    }
}
