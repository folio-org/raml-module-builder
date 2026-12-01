package org.folio.rest.persist.cache;

import io.vertx.core.Vertx;

/**
 * Schedules the return of an idle cached lease to Vert.x.
 */
public class ReleaseDelayObserver {
  private final long releaseDelayMillis;
  private final Vertx vertx;
  private Long timerId;

  public ReleaseDelayObserver(Vertx vertx, int releaseDelaySeconds) {
    this(vertx, releaseDelaySeconds * 1000L);
  }

  ReleaseDelayObserver(Vertx vertx, long releaseDelayMillis) {
    this.vertx = vertx;
    this.releaseDelayMillis = releaseDelayMillis;
  }

  public int getReleaseDelaySeconds() {
    return (int) (releaseDelayMillis / 1000);
  }

  public void startCountdown(Runnable whenDone) {
    startCountdown(releaseDelayMillis, whenDone);
  }

  void startCountdown(long delayMillis, Runnable whenDone) {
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
