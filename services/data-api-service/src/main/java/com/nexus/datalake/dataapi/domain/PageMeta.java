package com.nexus.datalake.dataapi.domain;

/** One page of a paged answer, with the total (contract {@code PageMeta}). */
public record PageMeta(int page, int pageSize, long totalItems, long totalPages) {

    public static PageMeta of(Paging paging, long totalItems) {
        long pages = (totalItems + paging.pageSize() - 1) / paging.pageSize();
        return new PageMeta(paging.page(), paging.pageSize(), totalItems, pages);
    }
}
