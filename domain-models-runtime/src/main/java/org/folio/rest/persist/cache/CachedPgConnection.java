package org.folio.rest.persist.cache;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.pgclient.PgConnection;
import io.vertx.pgclient.PgNotice;
import io.vertx.pgclient.PgNotification;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.PrepareOptions;
import io.vertx.sqlclient.PreparedQuery;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.Query;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowSet;
import io.vertx.sqlclient.Transaction;
import io.vertx.sqlclient.spi.DatabaseMetadata;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;

/**
 * Both wraps and implements a {@link PgConnection} to provide additional connection features to allow for tenant
 * connection sessions to be managed (reused). This allows clients to use the connection as they would normally.
 * Cached connections are contained in the {@link ConnectionCache}.
 * @see CachedConnectionManager
 * @see ReleaseDelayObserver
 */
public class CachedPgConnection implements PgConnection {
  private static final Logger LOG = LogManager.getLogger(CachedPgConnection.class);
  private final PgConnection connection;
  private final Pool pool;
  private final CachedConnectionManager manager;
  private final UUID sessionId;
  private String tenantId;
  private String schemaName;
  private long idleSince;
  private boolean available;
  private boolean returnedToPool;
  private Future<Void> closeResult;
  private Future<Void> poolReturn;
  private Handler<Void> closeHandler;

  private final ReleaseDelayObserver observer;
  private final SharedPoolTimeouts timeouts;
  private final long leaseStartedNanos;

  public CachedPgConnection(String tenantId,
                            String schemaName,
                            PgConnection connection,
                            CachedConnectionManager manager,
                            Vertx vertx,
                            int releaseDelaySeconds) {
    this(tenantId, schemaName, connection, manager, vertx, releaseDelaySeconds, null);
  }

  CachedPgConnection(String tenantId,
                     String schemaName,
                     PgConnection connection,
                     CachedConnectionManager manager,
                     Vertx vertx,
                     int releaseDelaySeconds,
                     Pool pool) {
    this(tenantId, schemaName, connection, manager, vertx,
        new SharedPoolTimeouts(releaseDelaySeconds * 1000L, 0, 0), pool, System.nanoTime());
  }

  CachedPgConnection(String tenantId, String schemaName, PgConnection connection,
                     CachedConnectionManager manager, Vertx vertx, SharedPoolTimeouts timeouts,
                     Pool pool, long leaseStartedNanos) {
    if (tenantId == null || tenantId.isEmpty() || connection == null || manager == null) {
      throw new IllegalArgumentException();
    }

    this.tenantId = tenantId;
    this.schemaName = schemaName;
    this.connection = connection;
    this.pool = pool;
    this.manager = manager;
    this.sessionId = UUID.randomUUID();
    this.idleSince = System.currentTimeMillis();
    this.timeouts = timeouts;
    this.leaseStartedNanos = leaseStartedNanos;
    observer = new ReleaseDelayObserver(vertx, timeouts.cacheMillis());
  }

  private CachedPgConnection(CachedPgConnection previous, Vertx vertx) {
    connection = previous.connection;
    pool = previous.pool;
    manager = previous.manager;
    sessionId = previous.sessionId;
    tenantId = previous.tenantId;
    schemaName = previous.schemaName;
    idleSince = previous.idleSince;
    timeouts = previous.timeouts;
    leaseStartedNanos = previous.leaseStartedNanos;
    observer = new ReleaseDelayObserver(vertx, timeouts.cacheMillis());
  }

  /** A new handle owns each checkout; an earlier borrower can only close its own handle. */
  CachedPgConnection checkout(Vertx vertx) {
    if (closeResult == null) {
      closeResult = Future.succeededFuture();
    }
    return new CachedPgConnection(this, vertx);
  }

  @Override
  public Future<Void> close() {
    synchronized (manager) {
      if (closeResult != null) {
        return closeResult;
      }
      // Publish the result before releasing: completing a pool checkout can invoke callbacks inline.
      var completion = Promise.<Void>promise();
      closeResult = completion.future();
      manager.releaseConnection(this).onComplete(result -> {
        completion.handle(result);
        if (closeHandler != null) {
          closeHandler.handle(null);
        }
      });
      return closeResult;
    }
  }

  void expireIfIdle() {
    manager.expireConnection(this);
  }

  Pool getPool() {
    return pool;
  }

  boolean isReturnedToPool() {
    return returnedToPool;
  }

  Future<Void> returnToPool() {
    synchronized (manager) {
      if (poolReturn != null) {
        return poolReturn;
      }
      var completion = Promise.<Void>promise();
      poolReturn = completion.future();
      returnedToPool = true;
      setUnavailable();
      manager.removeFromCache(this);
      poolReturn.onFailure(error -> LOG.warn("Failed to return connection session {} to pool", sessionId, error));
      try {
        connection.close().onComplete(completion);
      } catch (RuntimeException error) {
        completion.tryFail(error);
      }
      return poolReturn;
    }
  }

  boolean canCache() {
    return timeouts.cacheEnabled() && remainingLeaseMillis() > 0;
  }

  private long remainingLeaseMillis() {
    if (timeouts.maxLifetimeMillis() <= 0) {
      return Long.MAX_VALUE;
    }
    return timeouts.maxLifetimeMillis() - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - leaseStartedNanos);
  }

  void makeAvailableForReuse() {
    available = true;
    long cacheMillis = timeouts.cacheMillis() == 0 ? Long.MAX_VALUE : timeouts.cacheMillis();
    long delayMillis = Math.min(cacheMillis, remainingLeaseMillis());
    if (delayMillis != Long.MAX_VALUE) {
      observer.startCountdown(Math.max(1, delayMillis), this::handleReleaseDelayCompletion);
    }
  }

  @Override
  public PgConnection closeHandler(Handler<Void> handler) {
    LOG.debug("Calling closeHandler: Handler<Void>");
    closeHandler = handler;
    return this;
  }

  @Override
  public PgConnection notificationHandler(Handler<PgNotification> handler) {
    return connection.notificationHandler(handler);
  }

  @Override
  public PgConnection noticeHandler(Handler<PgNotice> handler) {
    return connection.noticeHandler(handler);
  }

  @Override
  public Future<Void> cancelRequest() {
    return connection.cancelRequest();
  }

  @Override
  public int processId() {
    return connection.processId();
  }

  @Override
  public int secretKey() {
    return connection.secretKey();
  }


  @Override
  public Future<PreparedStatement> prepare(String s) {
    return connection.prepare(s);
  }

  @Override
  public Future<PreparedStatement> prepare(String s, PrepareOptions prepareOptions) {
    return connection.prepare(s, prepareOptions);
  }

  @Override
  public PgConnection exceptionHandler(Handler<Throwable> handler) {
    return connection.exceptionHandler(handler);
  }

  @Override
  public Future<Transaction> begin() {
    return connection.begin();
  }

  @Override
  public Transaction transaction() {
    return connection.transaction();
  }

  @Override
  public boolean isSSL() {
    return connection.isSSL();
  }

  @Override
  public Query<RowSet<Row>> query(String s) {
    return connection.query(s);
  }

  @Override
  public PreparedQuery<RowSet<Row>> preparedQuery(String s) {
    return connection.preparedQuery(s);
  }

  @Override
  public PreparedQuery<RowSet<Row>> preparedQuery(String s, PrepareOptions prepareOptions) {
    return connection.preparedQuery(s, prepareOptions);
  }

  @Override
  public DatabaseMetadata databaseMetadata() {
    return connection.databaseMetadata();
  }

  public boolean isAvailable() {
    return available;
  }

  public void setAvailable() {
    available = true;
    idleSince = System.currentTimeMillis();
  }

  public void setUnavailable() {
    available = false;
    observer.cancelCountdown();
  }

  public UUID getSessionId() {
    return sessionId;
  }

  public String getTenantId() {
    return tenantId;
  }

  public String getSchemaName() {
    return schemaName;
  }

  public void setTenantAndSchema(String tenantId, String schemaName) {
    this.tenantId = tenantId;
    this.schemaName = schemaName;
  }

  public PgConnection getWrappedConnection() {
    return connection;
  }

  public long getIdleSince() {
    return idleSince;
  }

  private void handleReleaseDelayCompletion() {
    manager.expireConnection(this);
  }
}
