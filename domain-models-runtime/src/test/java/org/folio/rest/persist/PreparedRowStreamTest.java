package org.folio.rest.persist;

import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.sameInstance;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.*;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
class PreparedRowStreamTest {
  @Mock
  PreparedStatement mockedPreparedStatement;
  @Mock
  RowStream<Row> mockedRowStream;

  @Test
  void fetch() {
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedRowStream);
    assertThat(preparedRowStream.fetch(234), is(sameInstance(preparedRowStream)));
    verify(mockedRowStream).fetch(234);
  }

  @Test
  void pauseResume() {
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedRowStream);
    preparedRowStream.pause();
    verify(mockedRowStream, times(1)).pause();
    verify(mockedRowStream, never()).resume();
    preparedRowStream.resume();
    verify(mockedRowStream, times(1)).pause();
    verify(mockedRowStream, times(1)).resume();
  }

  @Test
  void exceptionHandlerOneFailure() {
    AtomicReference<Handler<Throwable>> exceptionHandler = new AtomicReference<>();
    when(mockedRowStream.exceptionHandler(any())).thenAnswer(i -> {
      exceptionHandler.set(i.getArgument(0));
      return mockedRowStream;
    });
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedRowStream);
    exceptionHandler.get().handle(new RuntimeException("foo"));
    assertThat(preparedRowStream.getResult().failed(), is(true));
    assertThat(preparedRowStream.getResult().cause().getMessage(), is("foo"));
  }

  @Test
  void exceptionHandlerTwoFailures() {
    AtomicReference<Handler<Throwable>> exceptionHandler = new AtomicReference<>();
    when(mockedRowStream.exceptionHandler(any())).thenAnswer(i -> {
      exceptionHandler.set(i.getArgument(0));
      return mockedRowStream;
    });
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedRowStream);
    exceptionHandler.get().handle(new RuntimeException("bar"));
    exceptionHandler.get().handle(new RuntimeException("baz"));
    assertThat(preparedRowStream.getResult().failed(), is(true));
    assertThat(preparedRowStream.getResult().cause().getMessage(), is("bar"));
  }

  @Test
  void exceptionAfterEnd() {
    AtomicReference<Handler<Void>> endHandler = new AtomicReference<>();
    when(mockedRowStream.endHandler(any())).thenAnswer(i -> {
      endHandler.set(i.getArgument(0));
      return mockedRowStream;
    });
    AtomicReference<Handler<Throwable>> exceptionHandler = new AtomicReference<>();
    when(mockedRowStream.exceptionHandler(any())).thenAnswer(i -> {
      exceptionHandler.set(i.getArgument(0));
      return mockedRowStream;
    });
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedRowStream);
    endHandler.get().handle(null);
    exceptionHandler.get().handle(new RuntimeException("foo"));
    assertThat(preparedRowStream.getResult().succeeded(), is(true));
  }

  @Test
  void close() {
    @SuppressWarnings("unchecked")
    RowStream<Row> rowStream = mock(RowStream.class);
    when(rowStream.close()).thenReturn(Future.succeededFuture());
    PreparedRowStream preparedRowStream = new PreparedRowStream(null, rowStream);
    preparedRowStream.close();
    verify(rowStream).close();
  }

  @Test
  void closeCompletesResult() {
    when(mockedRowStream.close()).thenReturn(Future.succeededFuture());
    when(mockedPreparedStatement.close()).thenReturn(Future.succeededFuture());
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedPreparedStatement, mockedRowStream);
    preparedRowStream.close();
    assertThat(preparedRowStream.getResult().succeeded(), is(true));
  }

  @Test
  void closeFailureCompletesResult() {
    when(mockedRowStream.close()).thenReturn(Future.failedFuture("foo"));
    when(mockedPreparedStatement.close()).thenReturn(Future.succeededFuture());
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedPreparedStatement, mockedRowStream);
    Future<Void> closed = preparedRowStream.close();
    assertThat(closed.cause().getMessage(), is("foo"));
    assertThat(preparedRowStream.getResult().succeeded(), is(true));
  }

  @Test
  void exceptionHandlerRunsBeforeResultFails() {
    AtomicReference<Handler<Throwable>> exceptionHandler = new AtomicReference<>();
    when(mockedRowStream.exceptionHandler(any())).thenAnswer(i -> {
      exceptionHandler.set(i.getArgument(0));
      return mockedRowStream;
    });
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedRowStream);
    AtomicBoolean completeInHandler = new AtomicBoolean(true);
    preparedRowStream.exceptionHandler(t -> completeInHandler.set(preparedRowStream.getResult().isComplete()));
    exceptionHandler.get().handle(new RuntimeException("foo"));
    assertThat(completeInHandler.get(), is(false));
    assertThat(preparedRowStream.getResult().cause().getMessage(), is("foo"));
  }

  @Test
  void exceptionHandlerThrowsStillFailsResult() {
    AtomicReference<Handler<Throwable>> exceptionHandler = new AtomicReference<>();
    when(mockedRowStream.exceptionHandler(any())).thenAnswer(i -> {
      exceptionHandler.set(i.getArgument(0));
      return mockedRowStream;
    });
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedRowStream);
    preparedRowStream.exceptionHandler(t -> {
      throw new IllegalStateException("bar");
    });
    RuntimeException foo = new RuntimeException("foo");
    Handler<Throwable> handler = exceptionHandler.get();
    IllegalStateException thrown =
        assertThrows(IllegalStateException.class, () -> handler.handle(foo));
    assertThat(thrown.getMessage(), is("bar"));
    assertThat(preparedRowStream.getResult().cause(), is(sameInstance(foo)));
  }

  @Test
  void closeInExceptionHandlerKeepsFailure() {
    AtomicReference<Handler<Throwable>> exceptionHandler = new AtomicReference<>();
    when(mockedRowStream.exceptionHandler(any())).thenAnswer(i -> {
      exceptionHandler.set(i.getArgument(0));
      return mockedRowStream;
    });
    when(mockedRowStream.close()).thenReturn(Future.succeededFuture());
    when(mockedPreparedStatement.close()).thenReturn(Future.succeededFuture());
    PreparedRowStream preparedRowStream = new PreparedRowStream(mockedPreparedStatement, mockedRowStream);
    preparedRowStream.exceptionHandler(t -> preparedRowStream.close());
    exceptionHandler.get().handle(new RuntimeException("foo"));
    assertThat(preparedRowStream.getResult().cause().getMessage(), is("foo"));
  }
}
