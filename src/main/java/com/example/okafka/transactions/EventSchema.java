package com.example.okafka.transactions;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;

public final class EventSchema {

    private static final String CREATE_PRODUCED_EVENTS = """
            create table produced_events (
                event_id varchar2(64) primary key,
                payload varchar2(4000) not null,
                produced_at timestamp default systimestamp not null
            )
            """;

    private static final String CREATE_CONSUMED_EVENTS = """
            create table consumed_events (
                event_id varchar2(64) primary key,
                payload varchar2(4000) not null,
                consumed_at timestamp default systimestamp not null
            )
            """;

    private EventSchema() {
    }

    public static void createTables(Connection connection) throws SQLException {
        createTableIfMissing(connection, CREATE_PRODUCED_EVENTS);
        createTableIfMissing(connection, CREATE_CONSUMED_EVENTS);
    }

    private static void createTableIfMissing(Connection connection, String ddl) throws SQLException {
        try (Statement statement = connection.createStatement()) {
            statement.execute(ddl);
        } catch (SQLException exception) {
            if (exception.getErrorCode() != 955) {
                throw exception;
            }
        }
    }
}
