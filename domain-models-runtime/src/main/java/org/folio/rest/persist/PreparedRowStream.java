package org.folio.rest.persist;

import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.sqlclient.PreparedStatement;
import io.vertx.sqlclient.Row;
import io.vertx.sqlclient.RowStream;
import io.vertx.sqlclient.Tuple;

/**
 * Extend a RowStream&lt;Row&gt; with a result {@link Future}.
 */
public class PreparedRowStream implements RowStream<Row> {
  private final PreparedStatement preparedStatement;
  private final RowStream<Row> rowStream;
  private Promise<Void> result = Promise.promise();
  private Handler<Throwable> exceptionHandler;
  private Handler<Void> endHandler;
  /** Set before the exceptionHandler runs, so that a close() from it cannot complete the result. */
  private boolean failed;

  public PreparedRowStream(RowStream<Row> rowStream) {
    this(null, rowStream);
  }

  /**
   * Constructor with PreparedStatement and RowStream&lt;Row&gt;.
   *
   * @param preparedStatement the query to execute, it is closed when this PreparedRowStream is closed
   */
  public PreparedRowStream(PreparedStatement preparedStatement, RowStream<Row> rowStream) {
    this.preparedStatement = preparedStatement;
    this.rowStream = rowStream;
    rowStream.exceptionHandler(t -> {
      failed = true;
      try {
        if (exceptionHandler != null) {
          exceptionHandler.handle(t);
        }
      } finally {
        result.tryFail(t);
      }
    });
    rowStream.endHandler(end -> {
      if (endHandler != null) {
        endHandler.handle(end);
      }
      result.tryComplete();
    });
  }

  /**
   * Create a RowStream&lt;Row&gt; using the preparedStatement, fetch and tuple.
   *
   * @param preparedStatement the query to execute, it is closed when this PreparedRowStream is closed
   * @param fetch the cursor fetch size
   * @param tuple the arguments for preparedStatement
   */
  public PreparedRowStream(PreparedStatement preparedStatement, int fetch, Tuple tuple) {
    this(preparedStatement, preparedStatement.createStream(fetch, tuple));
  }

  /**
   * Returns a Future that succeeds after {@link RowStream} has called its {@code endHandler}
   * or after {@link #close()}, and fails after {@link RowStream} has called its
   * {@code exceptionHandler}.
   */
  Future<Void> getResult() {
    return result.future();
  }

  @Override
  public RowStream<Row> fetch(long amount) {
    rowStream.fetch(amount);
    return this;
  }

  @Override
  public RowStream<Row> exceptionHandler(Handler<Throwable> exceptionHandler) {
    this.exceptionHandler = exceptionHandler;
    return this;
  }

  @Override
  public RowStream<Row> handler(Handler<Row> handler) {
    rowStream.handler(handler);
    return this;
  }

  @Override
  public RowStream<Row> pause() {
    rowStream.pause();
    return this;
  }

  @Override
  public RowStream<Row> resume() {
    rowStream.resume();
    return this;
  }

  @Override
  public RowStream<Row> endHandler(Handler<Void> endHandler) {
    this.endHandler = endHandler;
    return this;
  }

  /**
   * Close the RowStream and the PreparedStatement. Each PreparedStatement occupies
   * memory in the database that needs to be freed to avoid out-of-memory error.
   */
  @Override
  public Future<Void> close() {
    return rowStream.close().eventually(() -> {
      if (preparedStatement == null) {
        return Future.succeededFuture();
      }
      return preparedStatement.close();
    }).andThen(closed -> {
      if (!failed) {
        result.tryComplete();
      }
    });
  }
}
