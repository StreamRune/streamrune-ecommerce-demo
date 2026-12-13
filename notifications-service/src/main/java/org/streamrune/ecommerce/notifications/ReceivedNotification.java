package org.streamrune.ecommerce.notifications;

import com.fasterxml.jackson.annotation.JsonFormat;
import java.time.Instant;

/**
 * One row of {@code GET /received}, and the read model the projection stores per outbox entry id.
 *
 * <p>{@code receivedAt} is written with a fixed width, six fractional digits and {@code Z}: the
 * read-model store sorts a field by its JSON text, and text of one width sorts in time order.
 * Jackson's default ISO text drops trailing zeros, and {@code ...:05Z} would sort after {@code
 * ...:05.5Z}.
 */
public record ReceivedNotification(
    String type,
    String body,
    String entryId,
    @JsonFormat(
            shape = JsonFormat.Shape.STRING,
            pattern = "yyyy-MM-dd'T'HH:mm:ss.SSSSSSX",
            timezone = "UTC")
        Instant receivedAt) {}
