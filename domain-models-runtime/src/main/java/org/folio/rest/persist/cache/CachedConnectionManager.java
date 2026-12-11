package org.folio.rest.persist.cache;

import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.LogManager;
import org.folio.rest.persist.PostgresClient;
import org.folio.rest.persist.PostgresClientInitializer;
import org.folio.rest.tools.utils.Envs;
import io.vertx.core.Vertx;
import io.vertx.core.Future;
import io.vertx.pgclient.PgConnection;
import io.vertx.sqlclient.Pool;
import io.vertx.sqlclient.SqlConnection;
import java.util.IdentityHashMap;
import java.util.Map;

/**
 * Manages cached connections. Cached connections are tenant session connections. A session is a connection
 * which has the role and schema set for it for a given tenant. This allows for these session connections to be
 * reused to reduce round-trips to the database. The {@link ConnectionCache} is where these cached connections are
 * stored and which this manager manages.
 * @see ConnectionCache
 * @see ReleaseDelayObserver
 * @see CachedPgConnection
 */
public class CachedConnectionManager {
  private static final Logger LOG = LogManager.getLogger(CachedConnectionManager.class);
  private static final int MAX_POOL_SIZE =
      getIntFromEnvOrDefault(Envs.DB_MAXSHAREDPOOLSIZE, PostgresClient.DEFAULT_MAX_POOL_SIZE);
  private static final SharedPoolTimeouts LEGACY_SHARED_POOL_TIMEOUTS = SharedPoolTimeouts.of(
      getIntFromEnvOrDefault(Envs.DB_CONNECTIONRELEASEDELAY,
          PostgresClientInitializer.DEFAULT_CONNECTION_RELEASE_DELAY), 0);

  private final ConnectionCache connectionCache = new ConnectionCache();
  // IdentityHashMap uses reference identity, so Comparable keys cannot improve its lookups.
  @SuppressWarnings("java:S6411")
  private final Map<Pool, Integer> pendingAcquisitions = new IdentityHashMap<>();

  public int getCacheSize() {
    return connectionCache.size();
  }

  public synchronized void clearCache() {
    connectionCache.clear();
    LOG.debug("Cleared connection cache");
  }

  public synchronized void closeAllConnectionsInCache() {
    connectionCache.closeAll();
  }

  public synchronized void removeFromCache(CachedPgConnection connection)  {
    connectionCache.remove(connection);
  }

  /**
   * Try to add the provided connection to the cache. If the connection has already been added do nothing. Also
   * attempts to remove the oldest available connection if the cache is full (for any tenant).
   */
  public synchronized void tryAddToCache(CachedPgConnection connection) {
    connectionCache.tryAdd(connection);
    limitCacheSize();
  }

  /** Return leases to Vert.x while acquisitions are outstanding, rather than stranding its waiters. */
  synchronized Future<Void> releaseConnection(CachedPgConnection connection) {
    if (connection.isReturnedToPool() || pendingAcquisitions.containsKey(connection.getPool())
        || !connection.canCache()) {
      return connection.returnToPool();
    }
    connection.makeAvailableForReuse();
    tryAddToCache(connection);
    return connection.isReturnedToPool() ? connection.returnToPool() : Future.succeededFuture();
  }

  /** Recheck availability under the checkout lock, even if a cancelled timer was already dispatched. */
  synchronized void expireConnection(CachedPgConnection connection) {
    if (connection.isAvailable() && !connection.isReturnedToPool()) {
      connection.returnToPool();
    }
  }

  /**
   * Acquire a connection for the tenant. For new leases, the cache uses the idle budget from
   * {@code DB_CONNECTIONRELEASEDELAY} in milliseconds, read once when this class is loaded.
   * The default budget is 60,000 ms. See {@link SharedPoolTimeouts#of(int, int)} for how it is split.
   * This overload sets no lease lifetime limit. The caller must configure idle eviction on the supplied
   * Vert.x pool to close connections after their leases are returned.
   *
   * @deprecated Use {@link #getConnection(Vertx, Pool, String, String, SharedPoolTimeouts)} with
   *     the timeouts configured for the pool.
   */
  @Deprecated(since = "36.1.0")
  public Future<PgConnection> getConnection(Vertx vertx, Pool pool, String schemaName, String tenantId) {
    return getConnection(vertx, pool, schemaName, tenantId, LEGACY_SHARED_POOL_TIMEOUTS);
  }

  /** Acquire a tenant connection using the timeouts configured for the underlying pool. */
  public synchronized Future<PgConnection> getConnection(Vertx vertx, Pool pool, String schemaName, String tenantId,
                                                         SharedPoolTimeouts timeouts) {
    var previous = connectionCache.getAvailableConnection(tenantId, schemaName, pool).orElse(null);

    if (previous != null && previous.canCache()) {
      connectionCache.incrementHits();
      CachedPgConnection connection = previous.checkout(vertx);
      connectionCache.replace(previous, connection);

      // If it is being used from another tenant (recycled), we now need to set a new role and schema for it.
      if (!connection.getTenantId().equals(tenantId) || !connection.getSchemaName().equals(schemaName)) {
        return setRoleAndSchemaWithRecycle(schemaName, tenantId, connection);
      }

      var event = String.format("cache hit %s %s", connection.getTenantId(), connection.getSessionId());
      connectionCache.log(event);

      return Future.succeededFuture(connection);
    }
    if (previous != null) {
      // The lifetime can expire before the event loop dispatches the timer.
      previous.returnToPool();
    }

    connectionCache.incrementMisses();
    var event = String.format("cache miss %s", tenantId);
    connectionCache.log(event);

    // Create a new session. If the underlying PgPool is maxed out this connection request will be added to its
    // wait queue and will be completed when a connection is available in the underlying PgPool.
    return createConnectionSession(vertx, pool, schemaName, tenantId, timeouts);
  }

  private synchronized void acquisitionCompleted(Pool pool) {
    pendingAcquisitions.compute(pool, (key, count) -> count == 1 ? null : (count - 1));
  }

  private static int getIntFromEnvOrDefault(Envs envKey, int defaultValue) {
    String envValue = Envs.getEnv(envKey);
    if (envValue == null) {
      return defaultValue;
    }
    try {
      return Integer.parseInt(envValue);
    } catch (NumberFormatException e) {
      LOG.error("Environment variable has wrong format:: variable: {}, value: {}", envKey.name(), envValue);
      return defaultValue;
    }
  }

  private void limitCacheSize() {
    // The cache must not grow larger than the max pool size of the underlying pool.
    var cacheExhausted = connectionCache.size() >= MAX_POOL_SIZE;
    if (!cacheExhausted) {
      LOG.debug("Cache is not yet exhausted");
      return;
    }
    connectionCache.removeOldestAvailableAndClose();
  }

  private Future<PgConnection> createConnectionSession(Vertx vertx, Pool pool, String schemaName, String tenantId,
                                                        SharedPoolTimeouts timeouts) {
    connectionCache.setPoolSizeMetric(pool.size());
    pendingAcquisitions.merge(pool, 1, Integer::sum);
    Future<SqlConnection> acquisition;
    try {
      acquisition = pool.getConnection();
    } catch (RuntimeException error) {
      acquisitionCompleted(pool);
      throw error;
    }
    // Tenant setup holds a lease but is no longer waiting for the pool.
    return acquisition.andThen(result -> acquisitionCompleted(pool))
        .compose(sqlConnection -> setRoleAndSchema(vertx, pool, schemaName, tenantId, sqlConnection, timeouts));
  }

  private Future<PgConnection> setRoleAndSchema(Vertx vertx,
                                                Pool pool,
                                                String schemaName,
                                                String tenantId,
                                                SqlConnection sqlConnection,
                                                SharedPoolTimeouts timeouts) {
    // Only wrap raw PgConnection, never wrap CachedPgConnection
    if (sqlConnection instanceof CachedPgConnection) {
      throw new IllegalStateException("Attempted to wrap CachedPgConnection in another CachedPgConnection");
    }

    long leaseStartedNanos = System.nanoTime();
    String sql = getSqlToSetRoleAndSchema(schemaName, tenantId);
    return sqlConnection.query(sql).execute()
        .compose(r -> {
          var cachedConnection = new CachedPgConnection(tenantId, schemaName,
              (PgConnection) sqlConnection, this, vertx, timeouts, pool, leaseStartedNanos);

          connectionCache.incrementActive();
          connectionCache.incrementNewConnections();

          LOG.debug("Created new connection session for tenant {}: {}", tenantId, cachedConnection.getSessionId());

          return Future.succeededFuture((PgConnection) cachedConnection);
        })
        .onFailure(e -> {
          connectionCache.incrementNewConnectionErrors();
          sqlConnection.close();

          LOG.error("Failed to create connection session for tenant {}: {}", tenantId, e.getMessage());
        });
  }

  private Future<PgConnection> setRoleAndSchemaWithRecycle(String schemaName,
                                                           String tenantId,
                                                           CachedPgConnection connection) {
    String originalTenantId = connection.getTenantId();
    String sql = getSqlToSetRoleAndSchema(schemaName, tenantId);
    // Reuse existing CachedPgConnection
    return connection.query(sql).execute()
        .compose(result -> {
          // Update tenant id and schema metadata only AFTER SQL succeeds
          connection.setTenantAndSchema(tenantId, schemaName);
          connectionCache.incrementRecycled();

          LOG.debug("Recycled connection from {} to {}: {}", originalTenantId, tenantId, connection.getSessionId());

          return Future.succeededFuture((PgConnection) connection);
        })
        .onFailure(e -> {
          releaseConnection(connection); // Retains the original tenant identity on recycling failure.
          connectionCache.incrementRecycleErrors();

          LOG.error("Failed to recycle connection from {} to {}: {}", originalTenantId, tenantId, e.getMessage());
        });
  }

  private static String getSqlToSetRoleAndSchema(String schemaName, String tenantId) {
    return PostgresClient.DEFAULT_SCHEMA.equals(tenantId)
        ? "SET ROLE NONE; SET SCHEMA ''"
        : ("SET ROLE '" + schemaName + "'; SET SCHEMA '" + schemaName + "'");
  }
}
