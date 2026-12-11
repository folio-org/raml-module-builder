package org.folio.rest.persist.cache;

/** Millisecond timeouts used by the tenant cache and the underlying Vert.x pool. */
public record SharedPoolTimeouts(long cacheMillis, int poolIdleMillis, int maxLifetimeMillis) {
  // Give nearby requests a chance to reuse the tenant session without holding a pool slot for the full idle budget.
  private static final int MAX_CACHE_IDLE_MILLIS = 5_000;

  /**
   * Give the cache up to half the idle budget, capped at five seconds, and leave the rest for Vert.x.
   * For example, 60,000 ms gives the cache 5,000 ms and Vert.x 55,000 ms.
   * A nonpositive idle budget disables idle expiry in both layers. A 1 ms budget skips the cache
   * and gives Vert.x the full millisecond. The lease lifetime limit is independent of the idle budget.
   *
   * @param idleMillis combined idle budget in milliseconds
   * @param maxLifetimeMillis lease lifetime limit in milliseconds, or zero to disable it
   * @return timeouts for the tenant cache and Vert.x pool
   */
  public static SharedPoolTimeouts of(int idleMillis, int maxLifetimeMillis) {
    int idle = Math.max(0, idleMillis);
    int cache = Math.min(MAX_CACHE_IDLE_MILLIS, idle / 2);
    return new SharedPoolTimeouts(cache, idle - cache, maxLifetimeMillis);
  }

  boolean cacheEnabled() {
    return cacheMillis > 0 || poolIdleMillis == 0;
  }
}
