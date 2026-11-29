import { expect, type Page } from "@playwright/test";

export async function signIn(page: Page, email: string, password: string): Promise<void> {
  await page.goto("/login");
  // Gateway caps login at 5/minute per IP; desktop+phone projects share one stand.
  for (let attempt = 0; attempt < 8; attempt++) {
    await page.getByLabel("Email").fill(email);
    await page.getByLabel("Password").fill(password);
    await page.getByRole("button", { name: "Sign in" }).click();
    try {
      await expect(page).not.toHaveURL(/\/login/, { timeout: 5_000 });
      return;
    } catch {
      const notice = page.getByText(/Too many attempts/i);
      if (!(await notice.isVisible())) {
        throw new Error(`sign-in stayed on /login for ${email}`);
      }
      const text = (await notice.textContent()) ?? "";
      const seconds = Number(/(\d+)\s*s/i.exec(text)?.[1] ?? "15");
      await page.waitForTimeout((seconds + 1) * 1000);
    }
  }
  await expect(page).not.toHaveURL(/\/login/);
}
