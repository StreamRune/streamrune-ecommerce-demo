package org.streamrune.ecommerce.quarkus.config;

import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriInfo;
import jakarta.ws.rs.ext.ExceptionMapper;
import jakarta.ws.rs.ext.Provider;
import java.time.Instant;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.streamrune.core.EventStoreException;
import org.streamrune.core.crypto.SubjectForgottenException;

/**
 * Maps a wrapped terminal-erasure failure to 410 Gone.
 *
 * <p>When the event store appends a {@code CustomerRegistered} event for a crypto-shredded subject,
 * the encrypt step throws {@link SubjectForgottenException}, but the store wraps it: {@code
 * EventStoreException → JsonMappingException → SubjectForgottenException}. JAX-RS {@link
 * ExceptionMapper}s match the thrown type, not the cause chain (unlike Spring's resolver, which
 * unwraps), so {@link SubjectForgottenExceptionMapper} never sees the wrapped case. This mapper
 * catches the {@link EventStoreException} wrapper and, only when a {@link
 * SubjectForgottenException} is somewhere in its cause chain, returns 410 — the same status the
 * Spring app returns. Any other {@link EventStoreException} is logged and answered 500 with the
 * generic body Spring Boot gives an unexpected error. The exception's message is internal and stays
 * in the log.
 */
@Provider
public class CryptoShreddingFailureExceptionMapper implements ExceptionMapper<EventStoreException> {

  private static final Logger LOG =
      LoggerFactory.getLogger(CryptoShreddingFailureExceptionMapper.class);

  @Context UriInfo uriInfo;

  @Override
  public Response toResponse(EventStoreException e) {
    SubjectForgottenException forgotten = findForgotten(e);
    if (forgotten != null) {
      return Response.status(Response.Status.GONE).entity(forgotten.getMessage()).build();
    }
    String path = uriInfo.getRequestUri().getRawPath();
    LOG.error("{} failed in the event store", path, e);
    return Response.status(Response.Status.INTERNAL_SERVER_ERROR)
        .type(MediaType.APPLICATION_JSON)
        .entity(
            Map.of(
                "timestamp", Instant.now().toString(),
                "status", Response.Status.INTERNAL_SERVER_ERROR.getStatusCode(),
                "error", Response.Status.INTERNAL_SERVER_ERROR.getReasonPhrase(),
                "path", path))
        .build();
  }

  private static SubjectForgottenException findForgotten(Throwable t) {
    for (Throwable cur = t; cur != null; cur = cur.getCause()) {
      if (cur instanceof SubjectForgottenException sfe) {
        return sfe;
      }
      if (cur.getCause() == cur) {
        break;
      }
    }
    return null;
  }
}
