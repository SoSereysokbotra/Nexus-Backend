package com.nexus.datalake.dataapi.cache;

/**
 * Published by {@link SnapshotWatcher} when Trino answers its first poll, and again each time it
 * answers after being unreachable.
 */
public record TrinoAvailableEvent() {
}
