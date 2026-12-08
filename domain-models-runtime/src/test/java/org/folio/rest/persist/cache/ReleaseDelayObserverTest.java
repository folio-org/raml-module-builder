package org.folio.rest.persist.cache;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class ReleaseDelayObserverTest {
  private final Vertx vertx = mock(Vertx.class);
  private final ReleaseDelayObserver observer = new ReleaseDelayObserver(vertx);
  private final Runnable onExpiry = mock(Runnable.class);

  @Test
  void dispatchesOnlyWhenTheScheduledTimerFires() {
    ArgumentCaptor<Handler<Long>> timer = ArgumentCaptor.captor();
    observer.startCountdown(500, onExpiry);
    verify(vertx).setTimer(eq(500L), timer.capture());
    verifyNoInteractions(onExpiry);
    timer.getValue().handle(0L);
    verify(onExpiry).run();
  }

  @Test
  void cancelsSupersededAndStoppedCountdowns() {
    when(vertx.setTimer(eq(500L), any())).thenReturn(1L);
    when(vertx.setTimer(eq(1000L), any())).thenReturn(2L);
    observer.startCountdown(500, onExpiry);
    observer.startCountdown(1000, onExpiry);
    verify(vertx).cancelTimer(1L);
    observer.cancelCountdown();
    verify(vertx).cancelTimer(2L);
    verifyNoInteractions(onExpiry);
  }
}
