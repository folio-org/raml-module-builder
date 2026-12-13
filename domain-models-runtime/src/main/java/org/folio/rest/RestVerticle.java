package org.folio.rest;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Properties;
import java.util.UUID;

import io.vertx.core.Future;
import io.vertx.core.AbstractVerticle;
import io.vertx.core.AsyncResult;
import io.vertx.core.Context;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpServer;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.ext.web.Router;
import io.vertx.ext.web.handler.StaticHandler;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.folio.okapi.common.XOkapiHeaders;
import org.folio.rest.resource.DomainModelConsts;
import org.folio.rest.tools.client.HttpClientFactory;
import org.folio.rest.tools.client.test.HttpClientMock2;
import org.folio.rest.tools.utils.InterfaceToImpl;
import org.folio.rest.tools.utils.LogUtil;

public class RestVerticle extends AbstractVerticle {

  public static final String        OKAPI_HEADER_TENANT             = XOkapiHeaders.TENANT;
  public static final String        OKAPI_HEADER_TOKEN              = XOkapiHeaders.TOKEN;
  public static final String        OKAPI_HEADER_PREFIX             = "x-okapi";
  public static final String        OKAPI_USERID_HEADER             = XOkapiHeaders.USER_ID;
  public static final String        OKAPI_REQUESTID_HEADER          = XOkapiHeaders.REQUEST_ID;
  public static final String        STREAM_ID                       =  "STREAMED_ID";
  public static final String        STREAM_COMPLETE                 =  "COMPLETE";
  public static final String        STREAM_ABORT                    =  "STREAMED_ABORT";
  /**
   * Key of the verticle's {@link Router} in the verticle context. A route added for a path
   * that RMB already routes needs {@code order(-1)} to precede RMB's route.
   */
  public static final String        ROUTER_CONTEXT_KEY              = "org.folio.rest.RestVerticle.router";

  private static final String       HTTP_PORT_SETTING               = "http.port";
  private static final Logger       log                             = LogManager.getLogger(RestVerticle.class);
  private static String             deploymentId                     = "";

  private static HttpServerOptions httpServerOptions = new HttpServerOptions()
      .setCompressionSupported(true);
  private String packageOfImplementations;

  @Override
  public void start(Promise<Void> startPromise) throws Exception {

    readInGitProps();

    //process cmd line arguments
    cmdProcessing();

    deploymentId = UUID.randomUUID().toString();

    log.info("metrics enabled: {}", vertx.isMetricsEnabled());

    packageOfImplementations = config().getString("packageOfImplementations", DomainModelConsts.PACKAGE_OF_IMPLEMENTATIONS);

    // Create a router object.
    Router router = Router.router(vertx);
    context.put(ROUTER_CONTEXT_KEY, router);

    //single handler for all url calls other then documentation
    //which is handled separately
    //router.routeWithRegex("^(?!.*apidocs).*$").handler(rc -> route(mappedURLs, urlPaths, regex2Pattern, rc));
    // routes requests on “/assets/*” to resources stored in the “assets”
    // directory.
    router.route("/assets/*").handler(StaticHandler.create("assets"));

    // In the following example all requests to paths starting with
    // /apidocs/ will get served from the directory resources/apidocs:
    // example:
    // http://localhost:8181/apidocs/index.html?raml=raml/_patrons.raml
    router.route("/apidocs/*").handler(StaticHandler.create("apidocs"));

    RestRouting.populateRoutes(router, packageOfImplementations)
        .compose(x -> runHook())
        .compose(x -> {
          HttpServer server = vertx.createHttpServer(httpServerOptions);
          String portS = System.getProperty(HTTP_PORT_SETTING);
          int port;
          if (portS != null) {
            port = Integer.parseInt(portS);
            config().put(HTTP_PORT_SETTING, port);
          } else {
            // we are here if port was not passed via cmd line
            port = config().getInteger(HTTP_PORT_SETTING, 8081);
          }
          log.info("Listening port {}", port);
          return server.requestHandler(router).listen(port);
        })
        .<Void>compose(ret -> {
          try {
            // startup periodic impl if exists
            runPeriodicHook();
          } catch (Exception e) {
            log.error(e.getMessage(), e);
            return Future.failedFuture(e);
          }
          //check if mock mode requested and set sys param so that http client factory
          //can config itself accordingly
          String mockMode = config().getString(HttpClientMock2.MOCK_MODE);
          if (mockMode != null) {
            System.setProperty(HttpClientMock2.MOCK_MODE, mockMode);
            HttpClientFactory.setMockEnabled(true);
          }
          runPostDeployHook(res2 -> {
            if (!res2.succeeded()) {
              log.error(res2.cause().getMessage(), res2.cause());
            }
          });
          return Future.succeededFuture();
        })
        .onFailure(cause -> log.error(cause.getMessage(), cause))
        .onComplete(startPromise);
  }

  private void readInGitProps(){
    InputStream in = getClass().getClassLoader().getResourceAsStream("git.properties");
    if (in != null) {
      try {
        Properties prop = new Properties();
        prop.load(in);
        in.close();
        log.info("git: " + prop.getProperty("git.remote.origin.url")
                + " " + prop.getProperty("git.commit.id"));
      } catch (Exception e) {
        log.warn(e.getMessage());
      }
    }
  }

  @Override
  public void stop(Promise<Void> stopPromise) throws Exception {
    super.stop();
    // removes the .lck file associated with the log file
    LogUtil.closeLogger();
    runShutdownHook(v -> {
      if (v.succeeded()) {
        stopPromise.complete();
      } else {
        stopPromise.fail("shutdown hook failed....");
      }
    });
  }

  private ArrayList<Class<?>> convert2impl(String clazz, boolean allowMultiple)
      throws ClassNotFoundException, IOException {
    return InterfaceToImpl.convert2Impl(
        packageOfImplementations,
        DomainModelConsts.PACKAGE_OF_HOOK_INTERFACES + "." + clazz,
        allowMultiple);
  }

  /**
   * ONLY 1 Impl is allowed currently!
   * implementors of the InitAPI interface must call back the handler in there init() implementation like this:
   * resultHandler.handle(io.vertx.core.Future.succeededFuture(true)); or this will hang
   */
  private Future<Boolean> runHook() {
    try {
      ArrayList<Class<?>> aClass = convert2impl("InitAPI", false);
      final Promise<Boolean> promise = Promise.promise();
      final Handler<AsyncResult<Boolean>> handler = promise::handle;
      for (Class<?> value : aClass) {
        Class<?>[] paramArray = new Class[]{Vertx.class, Context.class, Handler.class};
        Method method = value.getMethod("init", paramArray);
        method.invoke(value.newInstance(), vertx, context, handler);
        log.info("Init hook called with implemented class named {}", value.getName());
      }
      return promise.future();
    } catch (ClassNotFoundException|NoSuchMethodException e) {
      // no hook implemented, this is fine, just startup normally then
      return Future.succeededFuture(Boolean.TRUE);
    } catch (Exception e) {
      return Future.failedFuture(e);
    }
  }

  /**
   * multiple impl allowed
   * @throws Exception
   */
  private void runPeriodicHook() throws Exception {
    try {
      ArrayList<Class<?>> aClass = convert2impl("PeriodicAPI", true);
      for (int i = 0; i < aClass.size(); i++) {
        Class<?>[] paramArray = new Class[] {};
        Method method = aClass.get(i).getMethod("runEvery", paramArray);
        Object delay = method.invoke(aClass.get(i).newInstance());
        log.info("Periodic hook called with implemented class named {}", aClass.get(i).getName());
        final int j = i;
        vertx.setPeriodic((Long) delay, aLong -> {
          try {
            Class<?>[] paramArray1 = new Class[] { Vertx.class, Context.class };
            Method method1 = aClass.get(j).getMethod("run", paramArray1);
            method1.invoke(aClass.get(j).newInstance(), vertx, context);
          } catch (Exception e) {
            log.error(e.getMessage(), e);
          }
        });
      }
    } catch (ClassNotFoundException e) {
      // no hook implemented, this is fine, just startup normally then
      log.info("No periodic implementation found, continuing with deployment");
    }
  }

  /**
   * ONE impl allowed
   */
  private void runPostDeployHook(Handler<AsyncResult<Boolean>> resultHandler) {
    try {
      ArrayList<Class<?>> aClass = convert2impl("PostDeployVerticle", true);
      for (Class<?> value : aClass) {
        Class<?>[] paramArray = new Class[]{Vertx.class, Context.class, Handler.class};
        Method method = value.getMethod("init", paramArray);
        method.invoke(value.newInstance(), vertx, context, resultHandler);
        log.info("Post Deploy Hook called with implemented class named {}", value.getName());
      }
    } catch (ClassNotFoundException e) {
      // no hook implemented, this is fine, just startup normally then
      log.info("No Post Deploy Hook implementation found, continuing with deployment");
    } catch (IOException|ReflectiveOperationException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * only one impl allowed
   * @param resultHandler
   * @throws Exception
   */
  private void runShutdownHook(Handler<AsyncResult<Void>> resultHandler) throws Exception {
    try {
      ArrayList<Class<?>> aClass = convert2impl("ShutdownAPI", false);
      for (Class<?> value : aClass) {
        Class<?>[] paramArray = new Class[]{Vertx.class, Context.class, Handler.class};
        Method method = value.getMethod("shutdown", paramArray);
        method.invoke(value.newInstance(), vertx, context, resultHandler);
        log.info("shutdown hook called with implemented class named {}", value.getName());
      }
    } catch (ClassNotFoundException e) {
      // no hook implemented, this is fine, just startup normally then
      log.info("No shutdown hook implementation found, continuing with shutdown");
      resultHandler.handle(io.vertx.core.Future.succeededFuture());
    }
  }

  private static void cmdProcessing() {
    var debugPackage = System.getProperty("debug_log_package");
    if (debugPackage != null && !debugPackage.isEmpty()) {
      log.info("Setting package {} to debug", debugPackage);
      LogUtil.updateLogConfiguration(debugPackage, "FINE");
    }
  }

  public static String getDeploymentId(){
    return deploymentId;
  }

  /**
   * Get HTTP server options to allow modification of defaults.
   *
   * <p>Modifying this can only be done in InitAPI hook.
   * @return options.
   */
  public static HttpServerOptions getHttpServerOptions() {
    return httpServerOptions;
  }
}
