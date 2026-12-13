import { expect, test } from '@playwright/test';

test.use({ serviceWorkers: 'block' });

for (const width of [390, 1280]) {
  test(`Packets uses the full Beacon workspace at ${width}px`, async ({ page }) => {
    await page.setViewportSize({ width, height: 800 });
    await page.addInitScript(() => localStorage.setItem('meshcore-cookie-consent-v1', '1'));
    await page.route('**/api/**', route => route.fulfill({ json: {} }));
    await page.route('**/tools/beacon/**', route => route.fulfill({
      contentType: 'text/html', body: '<title>Beacon</title><main>Packet filters</main>',
    }));
    await page.goto('/feed/packets');
    const frame = page.locator('iframe[title="Beacon raw packet feed"]');
    await expect(frame).toHaveAttribute('src', '/tools/beacon/packets.html');
    await expect(frame.contentFrame().getByText('Packet filters')).toBeVisible();
    await expect(page.getByRole('link', { name: 'Open full view' })).toHaveAttribute('href', '/tools/beacon/packets.html');
    const box = (await frame.boundingBox())!;
    expect(box.x + box.width).toBeCloseTo(width, 0);
    expect(box.y + box.height).toBeCloseTo(800, 0);
    await page.getByRole('button', { name: 'Reload view' }).click();
    await expect(frame.contentFrame().getByText('Packet filters')).toBeVisible();
  });
}
