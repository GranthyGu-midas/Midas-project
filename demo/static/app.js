import { PriceChart } from "./charts.js";
import { setupStrategy, renderStrategy } from "./strategy.js";

const $ = selector => document.querySelector(selector);
const number = new Intl.NumberFormat("en-US", { maximumFractionDigits: 0 });
const price = value => value == null ? "—" : value.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const quantity = value => value == null ? "—" : value.toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 5 });
const time = value => value ? new Date(value).toISOString().slice(11, 19) : "—";
const elapsed = milliseconds => `${String(Math.floor(milliseconds / 60000)).padStart(2, "0")}:${String(Math.floor(milliseconds / 1000) % 60).padStart(2, "0")}`;
const panels = new Map();
const labels = { ready: "READY", starting: "CONNECTING", bootstrap: "BOOTSTRAPPING", running: "REPLAYING", waiting: "WAITING FOR RECOVERY", paused: "PAUSED", complete: "COMPLETE", error: "ERROR" };
const actionNames = { start: "启动回放", pause: "暂停回放", shutdown: "关闭引擎", crash: "强制崩溃", recover: "恢复引擎", restart: "计划重启", new_session: "创建新会话", strategy_start: "启动策略并恢复账户", strategy_stop: "停止策略并撤单" };
let token = null;
let state = null;
let pending = false;
let followLog = true;
let lastLog = 0;
let session = null;
let instance = null;
let disconnected = false;
let requestError = null;

for (const [shard, symbol, description] of [["1", "BTC", "Bitcoin / USD"], ["2", "ETH", "Ethereum / USD"]]) {
  const fragment = $("#asset-template").content.cloneNode(true);
  const panel = fragment.querySelector(".asset");
  panel.dataset.shard = shard;
  panel.classList.add(symbol.toLowerCase());
  panel.querySelector(".symbol").textContent = symbol;
  const icon = document.createElementNS("http://www.w3.org/2000/svg", "svg");
  icon.setAttribute("viewBox", "0 0 24 24");
  icon.setAttribute("aria-hidden", "true");
  const shape = document.createElementNS("http://www.w3.org/2000/svg", "path");
  shape.setAttribute("d", symbol === "BTC" ? "M7 5h7a3.5 3.5 0 0 1 0 7H7m0 0h8a3.5 3.5 0 0 1 0 7H7m2-14v14m1-17v3m4-3v3m-4 14v3m4-3v3" : "M12 2 5 12l7 4 7-4-7-10Zm-7 13 7 7 7-7-7 4-7-4Z");
  icon.append(shape);
  panel.querySelector(".coin-icon").append(icon);
  panel.querySelector(".asset-description").textContent = description;
  panel.querySelector(".engine-name").textContent = `Shard ${shard}`;
  const chart = new PriceChart(panel.querySelector(".chart-wrap"));
  panel.querySelectorAll("[data-chart]").forEach(button => {
    button.addEventListener("click", () => {
      chart.mode = button.dataset.chart;
      panel.querySelectorAll("[data-chart]").forEach(item => {
        item.classList.toggle("selected", item === button);
        item.setAttribute("aria-pressed", String(item === button));
      });
      chart.draw();
    });
  });
  panel.querySelector(".interval").addEventListener("change", event => {
    chart.interval = Number(event.target.value);
    panel.querySelector(".interval-label").textContent = `${chart.interval / 1000}s`;
    if (state) render(state);
  });
  panel.querySelectorAll("[data-action]").forEach(button => {
    button.disabled = true;
    button.addEventListener("click", () => action(button.dataset.action, shard));
  });
  panels.set(shard, { panel, chart, lastTrade: null });
  $("#markets").append(fragment);
}

function banner(selector, message) {
  const element = $(selector);
  element.textContent = message || "";
  element.hidden = !message;
}

async function action(name, shard = null, strategy = null) {
  if (pending || !token || disconnected) return;
  requestError = null;
  pending = true;
  render(state);
  try {
    const response = await fetch("/api/action", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Demo-Token": token },
      body: JSON.stringify({ action: name, shard, speed: Number($("#speed").value), strategy }),
      signal: AbortSignal.timeout(6000),
    });
    const result = await response.json();
    if (!response.ok) throw new Error(result.error || "操作失败");
    state = await getState();
    render(state);
  } catch (error) {
    requestError = error.message;
  } finally {
    pending = false;
    if (state) render(state);
  }
}

setupStrategy(action);

$("#replay-toggle").addEventListener("click", () => {
  const active = state?.processes.chronoflow?.running;
  action(active ? "pause" : "start");
});
$("#new-session").addEventListener("click", () => action("new_session"));
$("#log-follow").addEventListener("click", () => {
  followLog = !followLog;
  $("#log-follow").textContent = `自动滚动：${followLog ? "开" : "关"}`;
  $("#log-follow").setAttribute("aria-pressed", String(followLog));
});

function bookRows(container, levels, maximum, ask) {
  let cumulative = 0;
  const rows = levels.map(level => {
    cumulative += level.quantity;
    return { ...level, cumulative };
  });
  while (rows.length < 5) rows.push(null);
  if (ask) rows.reverse();
  container.replaceChildren(...rows.map(row => {
    const element = document.createElement("div");
    element.className = "book-row depth";
    element.style.setProperty("--depth", `${row ? Math.min(100, row.cumulative / maximum * 100) : 0}%`);
    if (row) element.title = `${row.orders} orders · quantity ${row.quantity.toFixed(8)}`;
    for (const value of row ? [price(row.price), quantity(row.quantity), quantity(row.cumulative)] : ["—", "—", "—"]) {
      const cell = document.createElement("span");
      cell.textContent = value;
      element.append(cell);
    }
    return element;
  }));
}

function renderAsset(asset, dataset, now, busy) {
  const view = panels.get(asset.shard);
  const { panel, chart } = view;
  const find = selector => panel.querySelector(selector);
  const market = asset.market;
  find(".last-price").textContent = price(market.last);
  const change = find(".price-change");
  change.textContent = market.change == null ? "等待实际成交" : `${market.change >= 0 ? "+" : ""}${market.change.toFixed(2)}% · 本次回放`;
  change.className = `price-change mono ${market.change >= 0 ? "up" : "down"}`;
  find(".volume").textContent = quantity(market.volume);
  find(".fills").textContent = number.format(market.trade_count);
  find(".source-time").textContent = time(asset.source_ms);
  chart.update(market.candles, dataset);

  const book = asset.book;
  const age = book ? Math.max(0, now - book.timestamp_ms) : Infinity;
  const stale = !asset.online || age > 1500 * Math.max(1, state.publication_ms / 200) || disconnected;
  const badge = find(".feed-badge");
  badge.textContent = !book ? "WAITING" : stale ? "STALE" : `LIVE · ${state.publication_ms}ms`;
  badge.classList.toggle("stale", stale);
  find(".book-age").textContent = book ? `${stale ? "STALE " : ""}${(age / 1000).toFixed(1)}s` : "等待快照";
  const bids = book?.bids || [];
  const asks = book?.asks || [];
  const bidSize = bids.reduce((sum, level) => sum + level.quantity, 0);
  const askSize = asks.reduce((sum, level) => sum + level.quantity, 0);
  const maximum = Math.max(bidSize, askSize, .00000001);
  bookRows(find(".bids"), bids, maximum, false);
  bookRows(find(".asks"), asks, maximum, true);
  find(".mid-price").textContent = bids.length && asks.length ? price((bids[0].price + asks[0].price) / 2) : "—";
  find(".mid-price").title = "最优买卖价中点";
  const ratio = bidSize + askSize ? bidSize / (bidSize + askSize) * 100 : 50;
  find(".depth-ratio > span").style.width = `${ratio}%`;
  find(".book-ratio").textContent = bidSize + askSize ? `${ratio.toFixed(0)}% / ${(100 - ratio).toFixed(0)}%` : "—";
  if (view.lastTrade !== market.trades[0]?.id) {
    const previous = view.lastTrade;
    view.lastTrade = market.trades[0]?.id;
    const tape = find(".trade-tape");
    if (market.trades.length) {
      tape.replaceChildren(...market.trades.map((trade, index) => {
        const row = document.createElement("div");
        row.className = `trade-row ${trade.side === "buy" ? "up" : trade.side === "sell" ? "down" : ""}`;
        if (previous && index === 0) row.classList.add("new-trade");
        row.title = `Trade ${trade.id} · ${trade.background_only ? "background" : "strategy participation"} · aggressor ${trade.side} · quantity ${trade.quantity.toFixed(8)}`;
        for (const value of [time(trade.time), price(trade.price), quantity(trade.quantity)]) {
          const cell = document.createElement("span");
          cell.textContent = value;
          row.append(cell);
        }
        return row;
      }));
    } else {
      const placeholder = document.createElement("div");
      placeholder.className = "empty-table";
      placeholder.textContent = "尚无模拟成交";
      tape.replaceChildren(placeholder);
    }
  }

  const engine = asset.engine;
  const running = state.processes[`shard-${asset.shard}-${engine.active}`]?.running;
  find(".engine-dot").className = `engine-dot status-dot ${asset.online ? "" : "offline"}`;
  find(".engine-slot").textContent = engine.active || "—";
  find(".engine-phase").textContent = (!running ? "OFFLINE" : engine.phase || "starting").toUpperCase();
  find(".commit-label").textContent = `commit ${number.format(asset.commit.seq || 0)}`;
  find(".import-count").textContent = `已导入 ${number.format(asset.events)} 事件 · ${number.format(asset.bootstrap)} 初始订单`;
  const recovery = asset.recovery;
  find(".recovery-point").textContent = recovery ? `恢复点 #${recovery.input}` : "尚无恢复确认";
  find(".recovery-point").title = recovery ? `源时间 ${time(Number(BigInt(recovery.source_time_ns) / 1000000n))} UTC · input ${recovery.input}` : "ChronoFlow 建立会话时确认的已落盘位置";
  for (const button of panel.querySelectorAll("[data-action]")) {
    const needsOffline = button.dataset.action === "recover";
    button.disabled = busy || disconnected || !!state.transition || (needsOffline ? running : !running);
  }
}

function renderLogs(logs) {
  const log = $("#activity-log");
  const additions = logs.filter(entry => entry.id > lastLog);
  if (!additions.length) return;
  log.querySelector(".log-empty")?.remove();
  for (const entry of additions) {
    const row = document.createElement("div");
    row.className = `log-row ${entry.level}`;
    for (const [className, value] of [["log-time", new Date(entry.time).toLocaleTimeString("en-GB")], ["log-component", entry.component], ["log-message", entry.message]]) {
      const cell = document.createElement("span");
      cell.className = className;
      cell.textContent = value;
      row.append(cell);
    }
    log.append(row);
    lastLog = entry.id;
  }
  while (log.children.length > 200) log.firstElementChild.remove();
  if (followLog) log.scrollTop = log.scrollHeight;
}

function render(next) {
  if (!next) return;
  state = next;
  if (instance !== state.instance) {
    if (instance !== null) token = null;
    instance = state.instance;
    lastLog = 0;
    requestError = null;
    $("#speed").value = String(state.q.speed);
    $("#activity-log").replaceChildren();
  }
  if (session !== state.session) {
    session = state.session;
    for (const view of panels.values()) view.lastTrade = null;
  }
  const busy = Boolean(state.busy) || pending || state.closing;
  const active = Boolean(state.processes.chronoflow?.running);
  const hasImported = state.assets.some(asset => asset.input > 0);
  $("#replay-toggle").textContent = active ? "暂停回放" : state.q.state === "ready" && !hasImported ? "开始回放" : "继续回放";
  $("#replay-toggle").disabled = busy || disconnected || state.q.state === "complete" || !!state.transition;
  $("#new-session").disabled = busy || disconnected;
  $("#speed").disabled = active || busy || disconnected;
  if (active) $("#speed").value = String(state.q.speed);
  const events = state.assets.reduce((sum, asset) => sum + asset.events, 0);
  const bootstrap = state.assets.reduce((sum, asset) => sum + asset.bootstrap, 0);
  const trades = state.assets.reduce((sum, asset) => sum + asset.market.trade_count, 0);
  const percent = events / Math.max(1, state.dataset.events) * 100;
  const complete = events === state.dataset.events;
  const times = state.assets.map(asset => Math.max(0, asset.source_ms - state.dataset.start_ms));
  const sourceOffset = complete ? state.dataset.duration_ms : Math.min(...times, state.dataset.duration_ms);
  $("#event-count").textContent = number.format(events);
  $("#event-total").textContent = `/ ${number.format(state.dataset.events)}`;
  $("#trade-count").textContent = number.format(trades);
  $("#progress").value = percent;
  $("#progress-percent").textContent = `${percent.toFixed(1)}%`;
  $("#q-state").textContent = labels[state.q.state] || state.q.state;
  $("#source-clock").textContent = `${elapsed(sourceOffset)} / ${elapsed(state.dataset.duration_ms)}`;
  $("#progress-caption").textContent = bootstrap < state.dataset.bootstrap ? `初始订单 ${number.format(bootstrap)} / ${number.format(state.dataset.bootstrap)}` : "两 shard 已持久化的导入进度";
  const date = new Date(state.dataset.start_ms).toISOString().slice(0, 10);
  $("#source-window").textContent = `${state.dataset.venue.toUpperCase()} · ${date} · ${time(state.dataset.start_ms)}–${time(state.dataset.start_ms + state.dataset.duration_ms)} UTC`;
  let operation = "可在回放中关闭或强制终止单个引擎，再点击「恢复引擎」观察 ChronoFlow 续传。";
  if (state.busy) operation = `${actionNames[state.busy.action]}${state.busy.shard ? ` · Shard ${state.busy.shard}` : ""} 正在执行…`;
  else if (state.q.state === "waiting") operation = "ChronoFlow 正在等待引擎恢复；恢复后按持久化位置重新对齐计时并续传。";
  else if (state.q.state === "complete") operation = "回放完成。可以检查盘口、切换图表，或点击「新会话」重新进行实验。";
  else if (state.q.state === "paused") operation = "回放已暂停。点击「继续回放」将重新握手并从已落盘位置续传。";
  $("#operation").textContent = operation;
  $("#publication-period").textContent = `FIFO · 5 LEVELS · ${state.publication_ms} ms`;
  const observationErrors = state.assets.filter(asset => asset.online && asset.feed_error)
    .map(asset => `${asset.symbol} 观测失败：${asset.feed_error}`).join("；");
  banner("#error-banner", state.error || requestError || observationErrors);
  $("#services").replaceChildren(...[["router", "Router"], ["gateway", "Gateway"], ["publisher", "Publisher"], ["chronoflow", "ChronoFlow"], ["strategy", "Strategy"]].map(([key, name]) => {
    const element = document.createElement("span");
    element.className = "service";
    const dot = document.createElement("span");
    dot.className = `status-dot ${state.processes[key]?.running ? key === "chronoflow" && state.q.state === "waiting" ? "waiting" : "" : "offline"}`;
    element.append(dot, document.createTextNode(name));
    element.title = state.processes[key]?.running ? `PID ${state.processes[key].pid}` : "Not running";
    return element;
  }));
  for (const asset of state.assets) renderAsset(asset, state.dataset, state.now, busy);
  renderStrategy(state, busy, disconnected);
  renderLogs(state.logs);
  $("#session-detail").textContent = `${state.session}\nRouter :${state.ports.router_port} · Gateway :${state.ports.gateway_port}\nPublisher TCP :${state.ports.query_port} · UDP 239.10.10.1:${state.ports.multicast_port}\n${state.dataset.name}`;
}

async function getState() {
  const response = await fetch(token ? "/api/state" : "/api/bootstrap", { signal: AbortSignal.timeout(5000) });
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  const result = await response.json();
  if (result.token) token = result.token;
  return result;
}

async function poll() {
  try {
    const next = await getState();
    disconnected = false;
    banner("#connection-banner", next.closing ? "Demo 正在停止，数据和日志将被保留。" : null);
    render(next);
  } catch (error) {
    disconnected = true;
    token = null;
    banner("#connection-banner", "本地 demo 连接已断开。当前为最后观测到的数据；重新运行 demo/run.sh 后会自动连接。" );
    if (state) render({ ...state, now: Date.now() });
  } finally {
    window.setTimeout(poll, document.hidden ? 1000 : 200);
  }
}

poll();
