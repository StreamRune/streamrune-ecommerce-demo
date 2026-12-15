/**
 * Audit Log page smoke test.
 *
 * Uses mocked backend so the test always runs.  Verifies the page renders
 * the heading and does not crash.
 */

import { test, expect } from "@playwright/test";
import {
  actAs,
  mockBackendRoutes,
  collectConsoleErrors,
  recordApiRequests,
  requestsTo,
} from "./helpers";

test.describe("Audit Log page", () => {
  test("renders heading", async ({ page }) => {
    await mockBackendRoutes(page);
    const getErrors = collectConsoleErrors(page);

    await page.goto("/audit");

    // Audit Log requires ADMIN role.  GUEST (default when localStorage is
    // empty) sees "Access Restricted" instead of the heading — both are valid
    // rendered states that prove the page loaded without crashing.
    const headingOrGate = page
      .getByRole("heading", { name: "Audit Log" })
      .or(page.getByRole("heading", { name: "Access Restricted" }));
    await expect(headingOrGate.first()).toBeVisible();

    const errors = getErrors().filter(
      (e) =>
        !e.includes("EventSource") &&
        !e.includes("net::ERR_") &&
        !e.includes("Failed to fetch")
    );
    expect(errors, `Unexpected console errors: ${errors.join("\n")}`).toHaveLength(0);
  });

  test("a GUEST and a CUSTOMER send no audit request; an ADMIN does", async ({ page }) => {
    await mockBackendRoutes(page);
    const requests = recordApiRequests(page);

    await page.goto("/audit");
    await expect(page.getByText("Requires ADMIN role to view audit log.")).toBeVisible();

    await actAs(page, "CUSTOMER");
    await page.goto("/audit");
    await expect(page.getByText("Requires ADMIN role to view audit log.")).toBeVisible();
    expect(requestsTo(requests, "/api/audit")).toHaveLength(0);

    await actAs(page, "ADMIN");
    await page.goto("/audit");
    await expect(page.getByRole("heading", { name: "Audit Log" })).toBeVisible();
    // The heading is there before the list is asked for: wait for the request itself.
    await expect.poll(() => requestsTo(requests, "/api/audit").length).toBeGreaterThan(0);
    const sent = requestsTo(requests, "/api/audit");
    for (const request of sent) {
      expect(request.role).toBe("ADMIN");
      expect(request.userId).toBe("admin-1");
    }
  });

  test("rows a query wrote have no command id and still render as separate rows", async ({ page }) => {
    await mockBackendRoutes(page);
    const getErrors = collectConsoleErrors(page);
    const queryRow = (id: number) => ({
      id,
      commandId: "",
      commandType: "ComplianceReportQuery",
      aggregateId: "",
      userId: "admin-1",
      occurredAt: "2026-04-25T09:30:19Z",
      outcome: "SUCCESS",
      eventCount: 0,
    });
    await page.route("**/api/audit/commands**", (route) =>
      route.fulfill({
        status: 200,
        contentType: "application/json",
        body: JSON.stringify([queryRow(12), queryRow(11)]),
      })
    );

    await actAs(page, "ADMIN");
    await page.goto("/audit");

    await expect(page.getByRole("cell", { name: "ComplianceReportQuery" })).toHaveCount(2);
    await expect(page.getByRole("cell", { name: "—", exact: true })).toHaveCount(4);
    const keyErrors = getErrors().filter((e) => e.includes("same key"));
    expect(keyErrors, `Duplicate React keys: ${keyErrors.join("\n")}`).toHaveLength(0);
  });
});
