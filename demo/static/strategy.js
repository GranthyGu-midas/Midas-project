import { PnlChart } from "./pnl.js";

const $ = selector => document.querySelector(selector);
const format = value => value == null ? "—" : Number(value).toLocaleString("en-US", { maximumFractionDigits: 8 });
const money = value => value == null ? "—" : Number(value).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 2 });
const descriptions = {
  maker: "在最优买卖价挂 GTC 订单；根据行情撤单、改价或减量，并限制资金和持仓。",
  twap: "按固定时间间隔，以卖一价发送买入 IOC，直到累计实际买入达到目标。",
  imbalance: "根据五档买卖量不平衡买入 IOC；信号回落或持有超时后卖出新增持仓。",
};
const statusLabels = { ready: "READY", running: "CONNECTED", reconciling: "RECONCILING", stopped: "STOPPED", attention: "NEEDS RECONCILIATION" };
let initialized = null;
let profile = null;
let tableSignature = null;
let pnlChart = null;

function input(parent, name, label) {
  const element = document.createElement("label");
  element.append(document.createTextNode(label));
  const field = document.createElement("input");
  field.dataset.profile = name;
  field.inputMode = "decimal";
  field.required = true;
  element.append(field);
  parent.append(element);
}

export function setupStrategy(action) {
  pnlChart = new PnlChart($("#pnl-chart"));
  for (const symbol of ["BTC", "ETH"]) {
    const group = document.createElement("fieldset");
    const legend = document.createElement("legend");
    legend.textContent = symbol;
    group.append(legend);
    for (const [key, label] of [["initial_position", "初始持仓"], ["order_quantity", "单次订单量"], ["max_position", "持仓上限"], ["twap_target", "TWAP 累计买入目标"]]) {
      input(group, `products.${symbol}.${key}`, label);
    }
    $("#strategy-product-settings").append(group);
  }
  for (const [key, label] of [["fee_bps", "费用 · bps"], ["decision_ms", "做市决策间隔 · ms"], ["twap_interval_ms", "TWAP 间隔 · ms"], ["cooldown_ms", "不平衡策略冷却 · ms"], ["max_hold_ms", "最大持有时长 · ms"], ["imbalance_entry", "买入阈值 · 0 < I < 1"], ["imbalance_exit", "退出阈值 · -1 ≤ I"]]) {
    input($("#strategy-timer-settings"), key, label);
  }
  $("#strategy-kind").addEventListener("change", () => {
    $("#strategy-description").textContent = descriptions[$("#strategy-kind").value];
  });
  $("#strategy-form").addEventListener("submit", event => {
    event.preventDefault();
    if (!profile || $("#strategy-start").disabled) return;
    const result = structuredClone(profile);
    for (const field of document.querySelectorAll("[data-profile]")) {
      const keys = field.dataset.profile.split(".");
      const last = keys.pop();
      keys.reduce((object, key) => object[key], result)[last] = field.value.trim();
    }
    action("strategy_start", null, result);
  });
  $("#strategy-stop").addEventListener("click", () => action("strategy_stop"));
}

function table(selector, rows, className, empty) {
  const parent = $(selector);
  if (!rows.length) {
    const placeholder = document.createElement("div");
    placeholder.className = "empty-table";
    placeholder.textContent = empty;
    parent.replaceChildren(placeholder);
    return;
  }
  parent.replaceChildren(...rows.map(row => {
    const element = document.createElement("div");
    element.className = `${className} ${row.side === "buy" ? "up" : "down"}`;
    element.title = row.title;
    for (const text of row.cells) {
      const cell = document.createElement("span");
      cell.textContent = text;
      element.append(cell);
    }
    return element;
  }));
}

export function renderStrategy(state, busy, disconnected) {
  const strategy = state.strategy;
  if (!strategy) return;
  const key = `${state.session}:${strategy.configured}`;
  if (key !== initialized) {
    initialized = key;
    profile = structuredClone(strategy.profile);
    tableSignature = null;
    for (const field of document.querySelectorAll("[data-profile]")) {
      field.value = field.dataset.profile.split(".").reduce((value, key) => value[key], profile);
    }
  }
  const locked = strategy.configured || busy || disconnected;
  document.querySelectorAll("[data-profile]").forEach(field => { field.disabled = locked; });
  $("#strategy-description").textContent = descriptions[$("#strategy-kind").value];
  $("#strategy-start").disabled = busy || disconnected || strategy.running || !!state.transition;
  $("#strategy-start").textContent = strategy.running ? "策略已接入" : strategy.configured ? "继续策略回测" : "启动策略回测";
  $("#strategy-stop").disabled = busy || disconnected || !strategy.running;
  const status = $("#strategy-status");
  const waitingReplay = strategy.running && strategy.status === "running" && !strategy.summary?.replay_enabled;
  status.textContent = disconnected ? "DISCONNECTED" : strategy.running && !strategy.fresh ? "WAITING FOR REPORT" : waitingReplay ? "WAITING FOR REPLAY" : statusLabels[strategy.status];
  status.classList.toggle("stale", disconnected || strategy.status === "attention" || strategy.status === "reconciling");
  let notice = strategy.configured
    ? "本会话参数已固定，继续策略会重建原账户；如需更换策略或初始资金，请新建会话。停止策略会撤单并保留持仓。"
    : "可直接启动策略回测，也可在回放途中加入。系统自动以 1× 运行，初始盘口就绪后边回放边交易，无需等历史订单导入完成。";
  if (strategy.running && state.q.state === "bootstrap") {
    notice = "策略已连接，正在等待初始盘口及新行情；初始化完成后会自动参与历史订单流回放。";
  } else if (strategy.running && state.q.state === "paused") {
    notice = "回放已暂停，策略已暂停新增订单并撤销报价；继续回放后自动恢复交易。";
  } else if (strategy.running && state.q.state === "waiting") {
    notice = "等待引擎恢复，策略暂不新增订单；恢复回放和账户对账后继续。";
  } else if (state.q.state === "complete") {
    notice = "本段历史回放结束，策略停止新增订单并撤单，PnL 曲线已保留。请新建会话开始下一次回测。";
  }
  if (strategy.status === "attention") notice = "上次退出未确认撤单完成。请恢复引擎后继续同一策略以重建账户；不要把旧挂单当成已撤销。";
  if (strategy.error) notice = strategy.error;
  $("#strategy-notice").textContent = notice;
  const summary = strategy.summary;
  renderPerformance(strategy, state, disconnected);
  const confirmed = summary?.reconciled === true;
  const usable = confirmed && (!strategy.running || strategy.status === "running") && !disconnected && !strategy.error;
  $("#strategy-cash").textContent = usable ? money(summary.cash) : "—";
  $("#strategy-reserved").textContent = usable ? money(summary.reserved_cash) : "—";
  $("#strategy-fees").textContent = usable ? money(summary.fees) : "—";
  $("#strategy-counts").textContent = usable ? `${summary.trades} / ${summary.open_orders}` : "—";
  $("#strategy-account").textContent = `模拟账户 ${strategy.user} · Gateway ↔ StrategyRunner ← Publisher UDP / TCP`;
  $("#strategy-report-age").textContent = summary
    ? `${strategy.running ? `快照 ${Math.max(0, (state.now - summary.timestamp_ms) / 1000).toFixed(1)}s` : "上次退出快照"} · 重连 ${summary.reconnects}`
    : "等待账户快照";
  $("#strategy-report-age").title = strategy.report || "";
  $("#strategy-ledger-status").textContent = !usable ? "等待确认 · 暂不展示旧挂单" : strategy.running ? "账户已对账 · 每秒刷新" : "已停止 · 最后确认状态";
  $("#strategy-holdings").replaceChildren(...["BTC", "ETH"].map(symbol => {
    const holding = summary?.products?.[symbol];
    const element = document.createElement("div");
    const name = document.createElement("strong");
    name.textContent = symbol;
    const values = document.createElement("span");
    values.textContent = usable && holding ? `持仓 ${format(holding.position)} · 买入 ${format(holding.bought)} / 卖出 ${format(holding.sold)}` : "等待账户确认";
    const feed = document.createElement("span");
    const ready = strategy.running && !disconnected && strategy.markets[symbol];
    feed.className = `holding-feed ${ready ? "up" : "muted"}`;
    feed.textContent = ready ? "行情就绪" : strategy.running ? "等待可用行情 / 账户" : "未运行";
    element.append(name, values, feed);
    return element;
  }));
  const signature = JSON.stringify([state.session, usable, summary?.timestamp_ms]);
  if (signature !== tableSignature) {
    tableSignature = signature;
    table("#strategy-orders", usable ? (summary.orders || []).map(order => ({
      side: order.side,
      title: `Order ${order.id} · ${order.tif} · 原始 ${order.original} · 已撤 ${order.canceled}`,
      cells: [`${order.symbol} ${order.side === "buy" ? "BUY" : "SELL"}`, money(order.price), format(order.filled), format(order.remaining)],
    })) : [], "own-order-row", usable ? "当前无挂单" : "等待已对账的账户快照");
    table("#strategy-fills", usable ? (summary.recent_fills || []).map(fill => ({
      side: fill.side,
      title: `Trade ${fill.id} · Order ${fill.order_id} · ${new Date(fill.timestamp_ms).toISOString()}`,
      cells: [`${new Date(fill.timestamp_ms).toISOString().slice(11, 19)} ${fill.symbol}`, fill.side === "buy" ? "BUY" : "SELL", money(fill.price), format(fill.quantity)],
    })) : [], "own-fill-row", usable ? "尚无自己的成交" : "等待账户历史恢复");
  }
  const event = strategy.last_event;
  $("#strategy-last-event").textContent = event ? `${event.event} ${event.detail}` : "策略只使用 Publisher 行情和自己的 Gateway 回报。";
}


function renderPerformance(strategy, state, disconnected) {
  const performance = strategy.performance;
  if (!performance) return;
  const last = performance.last_valid;
  const valid = last && !disconnected && !performance.error && performance.last?.valid
    && (!strategy.running || state.now - performance.last.timestamp_ms <= 3000);
  const signed = value => `${value >= 0 ? "+" : ""}${Number(value).toLocaleString("en-US", { minimumFractionDigits: 2, maximumFractionDigits: 6 })}`;
  $("#pnl-net").textContent = last ? signed(last.net_pnl) : "—";
  $("#pnl-net").className = `mono ${last && last.net_pnl < 0 ? "down" : "up"}`;
  $("#pnl-equity").textContent = last ? money(last.equity) : "—";
  $("#pnl-return").textContent = last?.initial_equity > 0 ? `${(last.net_pnl / last.initial_equity * 100).toFixed(4)}%` : "—";
  $("#pnl-drawdown").textContent = last ? format(performance.max_drawdown) : "—";
  $("#pnl-status").textContent = performance.error ? "REPORT ERROR" : !last ? "WAITING FOR FIRST MARK"
    : !valid ? "LAST VALID VALUATION" : strategy.running ? "MARK TO MARKET" : "FINAL SNAPSHOT";
  $("#pnl-note").textContent = performance.error || (last
    ? `基准总资产 ${money(last.initial_equity)} USD · 已含费用 ${format(last.fees)} USD · 相对初始持仓不交易 ${signed(last.net_pnl - last.hold_pnl)} USD${last.carried_trades ? " · 既有账户：曲线从本次首次观测开始，过去收益未补算" : ""}${!valid ? " · 行情或账户待确认，保留最后有效估值" : ""}`
    : "首个有效行情建立基准；持仓按最优买卖价中点估值。净盈亏包含未实现盈亏和手续费。行情或账户待确认时，虚线沿用最后有效估值。");
  $("#pnl-note").title = performance.path;
  pnlChart.update(performance.points, state.dataset);
}
