package org.streamrune.ecommerce.queries.query;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;

import org.junit.jupiter.api.Test;
import org.streamrune.core.Cacheable;

/**
 * The storefront lists products to guests. The list is the same for every caller, so it is cached
 * once for all of them: under {@code Scope.USER} a request without an identity would bypass the
 * cache.
 */
class ListProductsTest {

  @Test
  void productListIsCachedOnceForEveryCaller() {
    Cacheable cacheable = ListProducts.class.getAnnotation(Cacheable.class);

    assertNotNull(cacheable);
    assertEquals(Cacheable.Scope.GLOBAL, cacheable.scope());
  }
}
