import { expect, test } from "@playwright/test";

import { signIn } from "./auth";
import { compose } from "./compose";

test("redis stop shows Fallback mode within 10s and start restores normal", async ({
  page,
}) => {
  await signIn(page, "viewer@featurestore.local", "demo-viewer-pass");
  await page.goto("/");

  // Mantine Alert exposes role="alert" (not status) in the a11y tree.
  const banner = page.getByRole("alert").filter({ hasText: "Fallback mode" });

  await compose(["stop", "redis"]);
  try {
    await expect(banner).toBeVisible({ timeout: 10_000 });
  } finally {
    await compose(["start", "redis"]);
    await compose(["up", "-d", "--no-deps", "features-worker", "features-api"]);
  }

  await expect(banner).toBeHidden({ timeout: 15_000 });
});
