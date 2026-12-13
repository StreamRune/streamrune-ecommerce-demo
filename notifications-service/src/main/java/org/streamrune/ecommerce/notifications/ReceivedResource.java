package org.streamrune.ecommerce.notifications;

import jakarta.ws.rs.GET;
import jakarta.ws.rs.HeaderParam;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;

/**
 * The service's two HTTP endpoints: what it received, for an operator, and whether it runs, for a
 * probe.
 *
 * <p><b>{@code GET /received} is ADMIN only.</b> It returns the body of every integration event the
 * service holds, and a body names an order, a payment or a product and can carry the reason a
 * customer typed when cancelling. The rule is the e-shop's definition of an {@code ADMIN}: the
 * {@code ADMIN} role together with an identity. Everyone else gets {@code 403}, a caller without
 * {@code X-User-Id} first of all. It shows the newest 200, newest first.
 *
 * <p><b>DEMO SHORTCUT, the gateway stand-in the tutorial's chapter 9 describes.</b> The identity
 * and the role are whatever the client sent in {@code X-User-Id} and {@code X-User-Role}. The
 * service shares no code with the e-shop, so it reads the two headers itself. A real deployment
 * authenticates the caller and derives the role from that identity.
 *
 * <p><b>{@code GET /health} is open and carries no body.</b> A {@code 200} says the service runs; a
 * probe needs no headers and learns nothing else.
 */
@Path("/")
public class ReceivedResource {

  private static final String ADMIN = "ADMIN";

  private final ReceivedNotificationsProjection received;

  public ReceivedResource(ReceivedNotificationsProjection received) {
    this.received = received;
  }

  @GET
  @Path("received")
  @Produces(MediaType.APPLICATION_JSON)
  public Response received(
      @HeaderParam("X-User-Id") String userId, @HeaderParam("X-User-Role") String role) {
    if (!isAdmin(userId, role)) {
      return Response.status(Response.Status.FORBIDDEN).build();
    }
    return Response.ok(received.newest()).build();
  }

  @GET
  @Path("health")
  public Response health() {
    return Response.ok().build();
  }

  /** An {@code ADMIN} is the role, spelled exactly, together with an identity. */
  private static boolean isAdmin(String userId, String role) {
    return userId != null && !userId.isBlank() && ADMIN.equals(role);
  }
}
