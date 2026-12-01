/* PnL rendering regression tests; Node only, no browser or live services needed. */
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");

function surface() {
  const strokes = [];
  const dots = [];
  let commands = [];
  let dash = [];
  const context = {
    scale() {},
    fillText() {},
    beginPath() { commands = []; },
    moveTo(x, y) { commands.push(["move", x, y]); },
    lineTo(x, y) { commands.push(["line", x, y]); },
    setLineDash(value) { dash = [...value]; },
    stroke() {
      strokes.push({ color: this.strokeStyle, dash: [...dash], commands: [...commands] });
    },
    arc(x, y) { dots.push([x, y]); },
    fill() {},
  };
  const attributes = {};
  const elements = {
    canvas: {
      clientWidth: 900,
      clientHeight: 235,
      getContext: () => context,
      addEventListener() {},
      setAttribute(name, value) { attributes[name] = value; },
    },
    ".chart-empty": { hidden: false },
    ".chart-tooltip": { hidden: true },
  };
  return { querySelector: name => elements[name], elements, strokes, dots, attributes };
}

async function main() {
  global.window = { devicePixelRatio: 1 };
  global.ResizeObserver = class { observe() {} };
  const code = fs.readFileSync(path.join(__dirname, "../static/pnl.js"), "utf8");
  const { PnlChart, valuationSeries } = await import(`data:text/javascript;base64,${Buffer.from(code).toString("base64")}`);

  const raw = [[1000, null, null], [1100, 10, 4], [1200, null, null],
    [2000, null, null], [2100, 8, 2], [2050, 9, 3]];
  const original = JSON.stringify(raw);
  assert.deepEqual(valuationSeries(raw), [
    [1100, 10, 4, true], [1200, 10, 4, false], [2000, 10, 4, false],
    [2100, 8, 2, true], [2100, 9, 3, true],
  ]);
  assert.equal(JSON.stringify(raw), original, "Display projection rewrote historical samples");

  const canvas = surface();
  const chart = new PnlChart(canvas);
  const points = [[0, 0, 0], [1000, 3, 1], [1200, null, null],
    [1800, null, null], [2000, -2, -1], [2400, 1, 2]];
  chart.update(points, { start_ms: 0 });
  const solid = canvas.strokes.filter(stroke => stroke.color === "#66dbc1");
  const held = canvas.strokes.filter(stroke => stroke.color === "#e9ba6b");
  assert.equal(solid.length, 2);
  assert.equal(held.length, 1);
  assert.deepEqual(held[0].dash, [3, 3]);
  assert.deepEqual(solid[0].commands.at(-1).slice(1), held[0].commands[0].slice(1),
    "Confirmed and held segments are disconnected");
  assert.deepEqual(held[0].commands.at(-1).slice(1), solid[1].commands[0].slice(1),
    "Recovery leaves a hole in the curve");
  const beforeRecovery = held[0].commands.slice(0, -1);
  assert.ok(beforeRecovery.every(command => command[2] === beforeRecovery[0][2]),
    "Unknown valuations were interpolated instead of held");
  assert.equal(held[0].commands.at(-1)[1], held[0].commands.at(-2)[1],
    "A recovered mark must update at its own time");

  chart.pointer = 80 + 1900 / 2400 * (900 - 22 - 80);
  chart.draw();
  const tooltip = canvas.elements[".chart-tooltip"];
  assert.match(tooltip.textContent, /\+3\.0000 USD/);
  assert.match(tooltip.textContent, /沿用最后有效估值/);
  assert.equal(tooltip.hidden, false);

  chart.update([[1000, 2, 1], [1500, null, null], [3000, null, null]], { start_ms: 0 });
  assert.equal(canvas.dots.at(-1)[0], 878, "An ongoing unavailable interval was cut off");
  assert.match(canvas.attributes["aria-label"], /last confirmed valuation/);
  chart.update([[1000, null, null]], { start_ms: 0 });
  assert.equal(canvas.elements[".chart-empty"].hidden, false);
  assert.equal(tooltip.hidden, true);
  assert.match(canvas.attributes["aria-label"], /waiting for the first valuation/);
  console.log("PASS PnL continuity, held intervals, recovery, source-time rewind and hover labels");
}

main().catch(error => { console.error(error); process.exitCode = 1; });
