/* Optional visual/interaction QA. Requires Playwright only on the test machine. */
const { chromium } = require("playwright");
const fs = require("node:fs");
const path = require("node:path");

async function main() {
  const url = process.env.DEMO_URL || "http://127.0.0.1:8091";
  const output = process.env.DEMO_SCREENSHOTS || path.resolve("build/demo-validation");
  fs.mkdirSync(output, { recursive: true });
  const browser = await chromium.launch({ headless: true });
  const page = await browser.newPage({ viewport: { width: 1500, height: 1140 }, deviceScaleFactor: 1 });
  const errors = [];
  page.on("pageerror", error => errors.push(error.message));
  try {
    await page.goto(url);
    await page.waitForFunction(() => !document.querySelector("#replay-toggle").disabled);
    await page.locator("#speed").selectOption("2");
    await page.screenshot({ path: path.join(output, "ready.png"), fullPage: true });
    await page.locator("#replay-toggle").click();
    await page.waitForFunction(() => Number(document.querySelector("#event-count").textContent.replaceAll(",", "")) > 100000, null, { timeout: 90000 });
    await page.waitForTimeout(3000);
    await page.screenshot({ path: path.join(output, "replaying.png"), fullPage: true });
    await page.locator('[data-shard="1"] [data-chart="line"]').click();
    await page.locator('[data-shard="1"] .interval').selectOption("1000");
    await page.locator("#replay-toggle").click();
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "PAUSED");
    await page.locator("#replay-toggle").click();
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "REPLAYING");
    await page.locator('[data-shard="1"] [data-action="shutdown"]').click();
    await page.waitForFunction(() => document.querySelector('[data-shard="1"] .engine-phase').textContent === "OFFLINE");
    await page.waitForTimeout(1800);
    await page.screenshot({ path: path.join(output, "shutdown.png"), fullPage: true });
    await page.locator('[data-shard="1"] [data-action="recover"]').click();
    await page.waitForFunction(() => document.querySelector('[data-shard="1"] .engine-phase').textContent === "ACTIVE");
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "REPLAYING");
    await page.locator('[data-shard="2"] [data-action="restart"]').click();
    await page.waitForFunction(() => document.querySelector('[data-shard="2"] .engine-slot').textContent === "B", null, { timeout: 60000 });
    await page.waitForFunction(() => !document.querySelector('[data-shard="2"] [data-action="restart"]').disabled);
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "REPLAYING");
    await page.screenshot({ path: path.join(output, "recovered.png"), fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.screenshot({ path: path.join(output, "mobile.png"), fullPage: true });
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth);
    if (overflow) throw new Error("Mobile page overflows horizontally");
    await page.getByRole("button", { name: "暂停回放", exact: true }).click();
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "PAUSED");
    if (errors.length) throw new Error(errors.join("\n"));
    console.log(JSON.stringify({ ok: true, screenshots: output, browser_errors: errors }, null, 2));
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
