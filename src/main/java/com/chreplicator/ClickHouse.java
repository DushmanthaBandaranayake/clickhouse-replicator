package com.chreplicator;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.SequenceInputStream;
import java.net.ConnectException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpRequest.BodyPublisher;
import java.net.http.HttpRequest.BodyPublishers;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandler;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

/** Talks to one ClickHouse server over its HTTP interface. */
public class ClickHouse {

    private static final Duration QUERY_TIMEOUT = Duration.ofMinutes(30);
    private static final Duration PING_TIMEOUT = Duration.ofSeconds(10);
    /** A transfer that moves no data for this long is abandoned, to be retried. */
    private static final Duration STALL_TIMEOUT = Duration.ofMinutes(20);
    /** ClickHouse drops an insert whose body pauses for 30 seconds, so this much is read before the insert is opened. */
    private static final int READ_AHEAD = 8 << 20;

    private static final Executor THREADS = Executors.newVirtualThreadPerTaskExecutor();
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .connectTimeout(Duration.ofSeconds(10))
            .proxy(HttpClient.Builder.NO_PROXY)
            .executor(THREADS)
            .build();

    private final String label;
    private final Config.Server server;
    private final Map<String, String> settings;

    /** @param settings ClickHouse settings sent with every request */
    public ClickHouse(String label, Config.Server server, Map<String, String> settings) {
        this.label = label;
        this.server = server;
        this.settings = Map.copyOf(settings);
    }

    /** One line of a query result. */
    public record Row(String[] values) {
        String text(int column) {
            return values[column];
        }

        /** Nulls and numbers beyond the signed range are not expected here. */
        long number(int column) {
            return Long.parseLong(values[column]);
        }

        Long numberOrNull(int column) {
            return values[column] == null ? null : number(column);
        }
    }

    public List<Row> query(String sql) {
        return query(sql, Map.of());
    }

    public List<Row> query(String sql, Map<String, String> extra) {
        var parameters = new LinkedHashMap<>(extra);
        parameters.put("wait_end_of_query", "1");  // so that a late failure is reported as an error, not as a short result
        HttpResponse<String> response = send(parameters, BodyPublishers.ofString(sql), BodyHandlers.ofString(), QUERY_TIMEOUT);
        checkForError(response, response.body(), false);
        List<Row> rows = new ArrayList<>();
        for (String line : response.body().split("\n")) {
            if (!line.isEmpty()) {
                rows.add(new Row(Sql.parseTabSeparated(line)));
            }
        }
        return rows;
    }

    /** Fails soon if the server does not answer. */
    public void ping() {
        HttpResponse<String> response = send(Map.of(), BodyPublishers.ofString("SELECT 1"), BodyHandlers.ofString(), PING_TIMEOUT);
        checkForError(response, response.body(), false);
    }

    public long number(String sql) {
        return query(sql).getFirst().number(0);
    }

    public void execute(String sql) {
        execute(sql, Map.of());
    }

    public void execute(String sql, Map<String, String> extra) {
        query(sql, extra);
    }

    /**
     * Streams a SELECT on this server into an INSERT on another one. Both sides use ClickHouse's own compressed,
     * checksummed blocks, so nothing is decoded here. A success does not prove that all rows arrived: ClickHouse
     * can end a failed SELECT with status 200, so the caller has to compare row counts.
     */
    void stream(String select, Map<String, String> selectSettings,
                ClickHouse target, String insert, Map<String, String> insertSettings, Transfer transfer) {
        var from = new LinkedHashMap<>(selectSettings);
        from.put("compress", "1");
        from.put("cancel_http_readonly_queries_on_client_close", "1");
        var to = new LinkedHashMap<>(insertSettings);
        to.put("decompress", "1");
        to.put("query", insert);

        HttpResponse<InputStream> selected = send(from, BodyPublishers.ofString(select), BodyHandlers.ofInputStream(), QUERY_TIMEOUT);
        try (QueryOutput data = new QueryOutput(selected.body())) {
            transfer.opened(data);
            if (selected.statusCode() != 200) {
                String answer = new String(data.readAllBytes(), StandardCharsets.UTF_8);
                checkForError(selected, data.error() == null ? answer : data.error(), true);
            }
            byte[] head = await(CompletableFuture.supplyAsync(() -> readAhead(data), THREADS), transfer);
            if (head.length == 0) {
                return;
            }
            InputStream body = transfer.meter(new SequenceInputStream(new ByteArrayInputStream(head), data));
            try {
                HttpResponse<String> inserted = target.await(
                        HTTP.sendAsync(target.request(to, BodyPublishers.ofInputStream(() -> body)), BodyHandlers.ofString()), transfer);
                target.checkForError(inserted, inserted.body(), true);
            } catch (ClickHouseException e) {
                // If this server fails halfway, the other one is the first to complain, about input that it cannot read.
                if (!transfer.isCancelled() && data.error() != null) {
                    throw reported(data.error());
                }
                if (!transfer.isCancelled() && data.failure() != null) {
                    throw unreadable(data.failure());
                }
                throw e;
            }
        } catch (IOException e) {
            throw unreadable(e);
        }
    }

    private ClickHouseException unreadable(IOException e) {
        return new ClickHouseException("Reading from the " + label + " failed: " + describe(e), e);
    }

    private ClickHouseException reported(String message) {
        return new ClickHouseException("The " + label + " reported: " + message.substring(0, Math.min(message.length(), 1000)), null);
    }

    private byte[] readAhead(InputStream data) {
        try {
            return data.readNBytes(READ_AHEAD);
        } catch (IOException e) {
            throw unreadable(e);
        }
    }

    private <T> T await(CompletableFuture<T> future, Transfer transfer) {
        while (true) {
            try {
                return future.get(5, TimeUnit.SECONDS);
            } catch (TimeoutException e) {
                if (transfer.isCancelled() || transfer.stalledFor(STALL_TIMEOUT)) {
                    future.cancel(true);
                    throw new ClickHouseException(transfer.isCancelled() ? "cancelled"
                            : "No data has moved for " + STALL_TIMEOUT.toMinutes() + " minutes", e);
                }
            } catch (ExecutionException e) {
                throw transfer.isCancelled() ? new ClickHouseException("cancelled", e) : failure(e.getCause());
            } catch (InterruptedException e) {
                future.cancel(true);
                Thread.currentThread().interrupt();
                throw new CancellationException("interrupted");
            }
        }
    }

    private <T> HttpResponse<T> send(Map<String, String> parameters, BodyPublisher body, BodyHandler<T> handler, Duration timeout) {
        CompletableFuture<HttpResponse<T>> future = HTTP.sendAsync(request(parameters, body), handler);
        try {
            return future.get(timeout.toSeconds(), TimeUnit.SECONDS);
        } catch (TimeoutException e) {
            future.cancel(true);
            throw new ClickHouseException("The " + label + " did not answer within " + timeout.toSeconds() + " seconds", e);
        } catch (ExecutionException e) {
            throw failure(e.getCause());
        } catch (InterruptedException e) {
            future.cancel(true);
            Thread.currentThread().interrupt();
            throw new CancellationException("interrupted");
        }
    }

    private HttpRequest request(Map<String, String> parameters, BodyPublisher body) {
        var all = new LinkedHashMap<>(settings);
        all.putAll(parameters);
        String query = all.entrySet().stream()
                .map(e -> encode(e.getKey()) + "=" + encode(e.getValue()))
                .collect(Collectors.joining("&"));
        return HttpRequest.newBuilder(URI.create(server.url().replaceAll("/+$", "") + "/?" + query))
                .header("X-ClickHouse-User", server.user())
                .header("X-ClickHouse-Key", server.password())
                .POST(body)
                .build();
    }

    private static String encode(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8);
    }

    /** @param expectEmpty whether any text at all in the answer means that the request failed */
    private void checkForError(HttpResponse<?> response, String body, boolean expectEmpty) {
        boolean failed = response.statusCode() != 200
                || response.headers().firstValue("X-ClickHouse-Exception-Code").isPresent()
                || expectEmpty && !body.isBlank();
        if (failed) {
            throw reported(body.isBlank() ? "HTTP status " + response.statusCode() : body.strip());
        }
    }

    private ClickHouseException failure(Throwable cause) {
        return cause instanceof ClickHouseException known ? known
                : new ClickHouseException("Connection to the " + label + " (" + server.url() + ") failed: " + describe(cause), cause);
    }

    private static String describe(Throwable e) {
        if (e instanceof ConnectException) {
            return e.getCause() instanceof UnresolvedAddressException ? "unknown host" : "could not connect";
        }
        return e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage();
    }
}
