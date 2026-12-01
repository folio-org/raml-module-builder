package org.folio.rest.persist.cache;

/** Millisecond timeouts used by the tenant cache and the underlying Vert.x pool. */
public record SharedPoolTimeouts(long cacheMillis, int poolIdleMillis, int maxLifetimeMillis) {
  private static final int MAX_CACHE_IDLE_MILLIS = 5_000;

  public static SharedPoolTimeouts of(int idleMillis, int maxLifetimeMillis) {
    // A positive budget must leave at least 1 ms for Vert.x; zero disables idle eviction.
    int idle = Math.max(0, idleMillis);
    int cache = Math.min(MAX_CACHE_IDLE_MILLIS, idle / 2);
    return new SharedPoolTimeouts(cache, idle - cache, maxLifetimeMillis);
  }

  boolean cacheEnabled() {
    return cacheMillis > 0 || poolIdleMillis == 0;
  }
}
