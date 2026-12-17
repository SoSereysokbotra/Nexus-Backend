package com.nexus.datalake.dataapi.domain;

import com.nexus.datalake.dataapi.error.BadFilterException;

import org.jspecify.annotations.Nullable;

/** {@code page} (1-based) and {@code pageSize} (1 to 200, default 50), checked (contract A5). */
public record Paging(int page, int pageSize) {

    public static final int DEFAULT_SIZE = 50;

    public static final int MAX_SIZE = 200;

    public static Paging of(@Nullable Integer page, @Nullable Integer pageSize) {
        int number = page == null ? 1 : page;
        int size = pageSize == null ? DEFAULT_SIZE : pageSize;
        if (number < 1) {
            throw new BadFilterException("page", "page must be 1 or more.");
        }
        if (size < 1 || size > MAX_SIZE) {
            throw new BadFilterException("pageSize", "pageSize must be between 1 and " + MAX_SIZE + ".");
        }
        return new Paging(number, size);
    }

    public long offset() {
        return (long) (this.page - 1) * this.pageSize;
    }
}
