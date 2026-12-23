package org.folio.rest.tools.utils;

import java.util.Map;
import java.util.regex.Pattern;
import org.apache.commons.collections4.map.CaseInsensitiveMap;
import org.folio.rest.RestVerticle;

/**
 * Utility functions for tenant handling.
 */
public final class TenantTool {
  /**
   * Allowed tenant id: a lower case letter followed by up to 30 lower case letters, digits or underscores.
   */
  public static final Pattern TENANT_ID_PATTERN = Pattern.compile("^[a-z][a-z0-9_]{0,30}$");

  private TenantTool() {
    throw new UnsupportedOperationException("Cannot instantiate utility class.");
  }

  /**
   * @param tenantId tenant to calculate the tenantId for
   * @return the tenantId, this is "folio_shared" if tenantId is null
   */
  public static String calculateTenantId(String tenantId) {
    if(tenantId == null){
      return "folio_shared";
    }
    return tenantId;
  }

  /**
   * Return the tenantId if available in the headers, or the default "folio_shared" if undefined.
   *
   * @param headers HTTP headers to use, may be empty, but not null; the keys of the map must be case insensitive,
   *    for example {@link CaseInsensitiveMap}
   */
  public static String tenantId(Map<String, String> headers) {
    return calculateTenantId(headers.get(RestVerticle.OKAPI_HEADER_TENANT));
  }

  /**
   * @return whether tenantId matches {@link #TENANT_ID_PATTERN}; false if tenantId is null
   */
  public static boolean isValidTenantId(String tenantId) {
    return tenantId != null && TENANT_ID_PATTERN.matcher(tenantId).matches();
  }
}
