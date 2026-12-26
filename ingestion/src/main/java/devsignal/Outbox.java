package devsignal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

final class Outbox implements AutoCloseable {
    private final Connection db;
    private final ObjectMapper json;

    Outbox(String database, ObjectMapper json) throws SQLException {
        this.json = json;
        db = DriverManager.getConnection("jdbc:sqlite:" + database);
        try (var sql = db.createStatement()) {
            sql.execute("PRAGMA busy_timeout = 5000");
            sql.execute("PRAGMA journal_mode = WAL");
            sql.execute("""
                    CREATE TABLE IF NOT EXISTS outbox (
                        event_id TEXT PRIMARY KEY, topic TEXT NOT NULL, body TEXT NOT NULL,
                        delivered INTEGER NOT NULL DEFAULT 0
                    )
                    """);
            sql.execute("CREATE INDEX IF NOT EXISTS pending ON outbox(delivered) WHERE delivered = 0");
        } catch (SQLException e) {
            db.close();
            throw e;
        }
    }

    synchronized boolean known(String id) {
        try (var query = db.prepareStatement("SELECT 1 FROM outbox WHERE event_id = ?")) {
            query.setString(1, id);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        } catch (SQLException e) {
            throw new IllegalStateException("could not check the outbox", e);
        }
    }

    synchronized int enqueue(List<Event> events) throws SQLException, JsonProcessingException {
        db.setAutoCommit(false);
        try (var insert = db.prepareStatement(
                "INSERT OR IGNORE INTO outbox (event_id, topic, body) VALUES (?, ?, ?)")) {
            int queued = 0;
            for (var event : events) {
                insert.setString(1, event.id());
                insert.setString(2, event.topic());
                insert.setString(3, json.writeValueAsString(event));
                queued += insert.executeUpdate();
            }
            db.commit();
            return queued;
        } catch (SQLException | JsonProcessingException e) {
            db.rollback();
            throw e;
        } finally {
            db.setAutoCommit(true);
        }
    }

    synchronized long pendingCount() throws SQLException {
        try (var statement = db.createStatement();
             var rows = statement.executeQuery("SELECT count(*) FROM outbox WHERE delivered = 0")) {
            rows.next();
            return rows.getLong(1);
        }
    }

    synchronized List<Pending> pending() throws SQLException {
        var events = new ArrayList<Pending>();
        try (var query = db.prepareStatement("""
                SELECT event_id, topic, body FROM outbox WHERE delivered = 0 ORDER BY rowid LIMIT 500
                """); var rows = query.executeQuery()) {
            while (rows.next()) {
                events.add(new Pending(rows.getString(1), rows.getString(2), rows.getString(3)));
            }
        }
        return events;
    }

    synchronized void delivered(String id) throws SQLException {
        try (var update = db.prepareStatement("UPDATE outbox SET delivered = 1 WHERE event_id = ?")) {
            update.setString(1, id);
            update.executeUpdate();
        }
    }

    @Override
    public synchronized void close() throws SQLException {
        db.close();
    }

    record Pending(String id, String topic, String body) {
    }
}
