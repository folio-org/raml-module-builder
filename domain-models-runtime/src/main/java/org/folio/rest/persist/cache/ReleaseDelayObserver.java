package org.folio.rest.persist.cache;

import io.vertx.core.Vertx;

/**
 * Schedules the return of an idle cached lease to Vert.x.
 */
public class ReleaseDelayObserver {
  private final int legacyReleaseDelaySeconds;
  private final Vertx vertx;
  private Long timerId;

  public ReleaseDelayObserver(Vertx vertx) {
    this.vertx = vertx;
    this.legacyReleaseDelaySeconds = 0;
  }

  /** @deprecated Use {@link #ReleaseDelayObserver(Vertx)} and {@link #startCountdown(long, Runnable)}. */
  @Deprecated(since = "36.1.0")
  public ReleaseDelayObserver(Vertx vertx, int releaseDelaySeconds) {
    this.vertx = vertx;
    this.legacyReleaseDelaySeconds = releaseDelaySeconds;
  }

  /** @deprecated Supply the delay to {@link #startCountdown(long, Runnable)}. */
  @Deprecated(since = "36.1.0")
  public int getReleaseDelaySeconds() {
    return legacyReleaseDelaySeconds;
  }

  /** @deprecated Use {@link #startCountdown(long, Runnable)}. */
  @Deprecated(since = "36.1.0")
  public void startCountdown(Runnable whenDone) {
    startCountdown(legacyReleaseDelaySeconds * 1000L, whenDone);
  }

  /** Schedule the callback after the given number of milliseconds. A zero delay schedules no timer. */
  public void startCountdown(long delayMillis, Runnable whenDone) {
    if (delayMillis == 0) {
      return;
    }

    if (timerId != null) {
      vertx.cancelTimer(this.timerId);
    }

    timerId = vertx.setTimer(delayMillis, id -> {
      timerId = null;
      whenDone.run();
    });
  }

  public void cancelCountdown() {
    if (timerId != null) {
      vertx.cancelTimer(timerId);
      timerId = null;
    }
  }
}
