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
    await page.locator("#speed").selectOption("1");
    await page.locator("#strategy-kind").selectOption("twap");
    await page.locator("#strategy-cash-input").fill("25000");
    await page.locator(".strategy-settings > summary").click();
    await page.locator('[data-profile="products.BTC.initial_position"]').fill("0");
    await page.locator('[data-profile="products.ETH.initial_position"]').fill("0");
    await page.locator('[data-profile="products.BTC.twap_target"]').fill("0.003");
    await page.locator('[data-profile="products.ETH.twap_target"]').fill("0.03");
    await page.locator('[data-profile="twap_interval_ms"]').fill("500");
    await page.screenshot({ path: path.join(output, "ready.png"), fullPage: true });
    await page.waitForFunction(() => !document.querySelector("#strategy-start").disabled, null, { timeout: 90000 });
    await page.locator("#strategy-start").click();
    await page.waitForFunction(() => document.querySelectorAll("#strategy-fills .own-fill-row").length >= 2);
    await page.waitForFunction(() => document.querySelector("#pnl-net").textContent !== "—"
      && document.querySelector("#pnl-chart canvas").getAttribute("aria-label").includes("samples"));
    if (await page.locator("#q-state").textContent() !== "REPLAYING") throw new Error("Strategy did not trade during replay");
    if (!(await page.locator("#strategy-kind").isDisabled())) throw new Error("Strategy baseline was not locked");
    if (!(await page.locator("#speed").isDisabled())) throw new Error("Experiment speed was not locked");
    await page.locator(".strategy-settings > summary").click();
    await page.screenshot({ path: path.join(output, "strategy-twap.png"), fullPage: true });
    await page.locator("#strategy-stop").click();
    await page.waitForFunction(() => document.querySelector("#strategy-status").textContent === "STOPPED");
    await page.locator("#new-session").click();
    await page.waitForFunction(() => !document.querySelector("#strategy-kind").disabled);
    if (await page.locator("#strategy-kind").inputValue() !== "maker") throw new Error("New session retained old profile");
    await page.locator("#speed").selectOption("5");
    await page.locator("#replay-toggle").click();
    await page.waitForFunction(() => !document.querySelector("#strategy-start").disabled, null, { timeout: 90000 });
    await page.locator("#strategy-start").click();
    await page.waitForFunction(() => document.querySelectorAll("#strategy-orders .own-order-row").length > 0);
    if (await page.locator("#speed").inputValue() !== "5") throw new Error("Mid-replay strategy join changed the selected speed");
    await page.waitForFunction(() => document.querySelector("#publication-period").textContent.includes("40 ms")
      && document.querySelector('[data-shard="1"] .feed-badge').textContent === "LIVE · 40ms");
    await page.screenshot({ path: path.join(output, "replaying.png"), fullPage: true });
    await page.locator('[data-shard="1"] [data-chart="line"]').click();
    await page.locator('[data-shard="1"] .interval').selectOption("1000");
    await page.locator("#replay-toggle").click();
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "PAUSED");
    await page.waitForFunction(() => document.querySelector("#strategy-status").textContent === "WAITING FOR REPLAY"
      && document.querySelectorAll("#strategy-orders .own-order-row").length === 0);
    if (await page.locator("#speed").isDisabled()) throw new Error("Paused strategy replay kept speed locked");
    await page.locator("#speed").selectOption("2");
    await page.locator("#replay-toggle").click();
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "REPLAYING");
    await page.waitForFunction(() => document.querySelector("#publication-period").textContent.includes("100 ms"));
    await page.waitForFunction(() => document.querySelector("#strategy-status").textContent === "CONNECTED");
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
    await page.waitForFunction(() => document.querySelector("#strategy-status").textContent === "CONNECTED"
      && document.querySelectorAll("#strategy-orders .own-order-row").length > 0);
    await page.screenshot({ path: path.join(output, "recovered.png"), fullPage: true });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.screenshot({ path: path.join(output, "mobile.png"), fullPage: true });
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth > window.innerWidth);
    if (overflow) throw new Error("Mobile page overflows horizontally");
    await page.getByRole("button", { name: "暂停回放", exact: true }).click();
    await page.waitForFunction(() => document.querySelector("#q-state").textContent === "PAUSED");
    await page.locator("#strategy-stop").click();
    await page.waitForFunction(() => document.querySelector("#strategy-status").textContent === "STOPPED");
    if (await page.locator("#strategy-orders .own-order-row").count()) throw new Error("Stopped strategy still has orders");
    if (errors.length) throw new Error(errors.join("\n"));
    console.log(JSON.stringify({ ok: true, screenshots: output, browser_errors: errors }, null, 2));
  } finally {
    await browser.close();
  }
}

main().catch(error => { console.error(error); process.exitCode = 1; });
