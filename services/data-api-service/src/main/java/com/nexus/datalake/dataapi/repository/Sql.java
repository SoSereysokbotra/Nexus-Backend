package com.nexus.datalake.dataapi.repository;

import java.util.regex.Pattern;

/** Names that go into SQL text rather than parameters: table names are checked first. */
final class Sql {

    private static final Pattern TABLE = Pattern.compile("[a-z][a-z0-9_]*");

    private Sql() {
    }

    static String table(String name) {
        if (!TABLE.matcher(name).matches()) {
            throw new IllegalArgumentException("Not a table name: " + name);
        }
        return name;
    }
}
