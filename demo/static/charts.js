const UP = "#66dbc1";
const DOWN = "#ef8393";

export function aggregate(candles, interval) {
  const result = [];
  for (const candle of candles) {
    const time = Math.floor(candle[0] / interval) * interval;
    const previous = result[result.length - 1];
    if (!previous || previous[0] !== time) {
      result.push([time, ...candle.slice(1)]);
    } else {
      previous[2] = Math.max(previous[2], candle[2]);
      previous[3] = Math.min(previous[3], candle[3]);
      previous[4] = candle[4];
      previous[5] += candle[5];
    }
  }
  return result;
}

function clock(time) {
  return new Date(time).toISOString().slice(11, 19);
}

export class PriceChart {
  constructor(element) {
    this.canvas = element.querySelector("canvas");
    this.empty = element.querySelector(".chart-empty");
    this.tooltip = element.querySelector(".chart-tooltip");
    this.mode = "candles";
    this.interval = 5000;
    this.rows = [];
    this.start = 0;
    this.duration = 300000;
    this.pointer = null;
    this.resize = new ResizeObserver(() => this.draw());
    this.resize.observe(this.canvas);
    this.canvas.addEventListener("pointermove", (event) => {
      const box = this.canvas.getBoundingClientRect();
      this.pointer = event.clientX - box.left;
      this.draw();
    });
    this.canvas.addEventListener("pointerleave", () => {
      this.pointer = null;
      this.tooltip.hidden = true;
      this.draw();
    });
  }

  update(candles, dataset) {
    this.start = dataset.start_ms;
    this.duration = dataset.duration_ms;
    this.rows = aggregate(candles, this.interval);
    this.empty.hidden = this.rows.length !== 0;
    this.draw();
  }

  draw() {
    const width = this.canvas.clientWidth;
    const height = this.canvas.clientHeight;
    if (!width || !height) return;
    const ratio = window.devicePixelRatio || 1;
    this.canvas.width = Math.round(width * ratio);
    this.canvas.height = Math.round(height * ratio);
    const ctx = this.canvas.getContext("2d");
    ctx.scale(ratio, ratio);
    const left = 16;
    const right = width - 76;
    const top = 20;
    const bottom = height - 63;
    const volumeBottom = height - 27;
    const rows = this.rows;
    const firstTime = this.start;
    const lastTime = rows.length ? rows[rows.length - 1][0] : firstTime;
    const endTime = firstTime + Math.min(this.duration, Math.max(60000, lastTime - firstTime + 10000));
    let low = rows.length ? Math.min(...rows.map(row => row[3])) : 0;
    let high = rows.length ? Math.max(...rows.map(row => row[2])) : 1;
    const margin = Math.max((high - low) * .18, high * .00004, .01);
    high += margin;
    low -= margin;
    const x = time => left + (time - firstTime) / Math.max(1, endTime - firstTime) * (right - left);
    const y = price => top + (high - price) / (high - low) * (bottom - top);
    ctx.font = '10px Consolas, "Liberation Mono", monospace';
    ctx.lineWidth = 1;
    for (let index = 0; index <= 4; index += 1) {
      const position = top + (bottom - top) * index / 4;
      ctx.strokeStyle = "#23303a";
      ctx.beginPath();
      ctx.moveTo(left, position + .5);
      ctx.lineTo(right, position + .5);
      ctx.stroke();
      ctx.fillStyle = "#8195a4";
      if (rows.length) ctx.fillText((high - (high - low) * index / 4).toFixed(2), right + 8, position + 3);
    }
    const timeTicks = width < 500 ? 2 : 4;
    for (let index = 0; index <= timeTicks; index += 1) {
      const time = firstTime + (endTime - firstTime) * index / timeTicks;
      const position = x(time);
      ctx.strokeStyle = "#1e2a34";
      ctx.beginPath();
      ctx.moveTo(position + .5, top);
      ctx.lineTo(position + .5, volumeBottom);
      ctx.stroke();
      ctx.fillStyle = "#8195a4";
      ctx.textAlign = index === 0 ? "left" : "center";
      if (firstTime) ctx.fillText(clock(time), position, height - 9);
    }
    ctx.textAlign = "left";
    ctx.fillStyle = "#617887";
    ctx.fillText("VOL", right + 8, volumeBottom - 4);
    if (!rows.length) return;

    const candleWidth = Math.max(1, Math.min(14, (right - left) * this.interval / (endTime - firstTime) * .65));
    const maxVolume = Math.max(...rows.map(row => row[5]), .00000001);
    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, right - left, volumeBottom - top);
    ctx.clip();
    for (const row of rows) {
      const center = x(row[0] + this.interval / 2);
      const rising = row[4] >= row[1];
      ctx.fillStyle = rising ? "#28544c" : "#593642";
      const barHeight = row[5] / maxVolume * 25;
      ctx.fillRect(center - candleWidth / 2, volumeBottom - barHeight, candleWidth, barHeight);
      if (this.mode !== "candles") continue;
      ctx.strokeStyle = rising ? UP : DOWN;
      ctx.fillStyle = ctx.strokeStyle;
      ctx.beginPath();
      ctx.moveTo(center, y(row[2]));
      ctx.lineTo(center, y(row[3]));
      ctx.stroke();
      ctx.fillRect(center - candleWidth / 2, Math.min(y(row[1]), y(row[4])),
                   candleWidth, Math.max(1.5, Math.abs(y(row[1]) - y(row[4]))));
    }
    if (this.mode === "line") {
      ctx.beginPath();
      rows.forEach((row, index) => {
        if (index === 0) ctx.moveTo(x(row[0] + this.interval / 2), y(row[4]));
        else ctx.lineTo(x(row[0] + this.interval / 2), y(row[4]));
      });
      ctx.strokeStyle = UP;
      ctx.lineWidth = 1.7;
      ctx.stroke();
      const last = rows[rows.length - 1];
      ctx.lineTo(x(last[0] + this.interval / 2), bottom);
      ctx.lineTo(x(rows[0][0] + this.interval / 2), bottom);
      ctx.closePath();
      const gradient = ctx.createLinearGradient(0, top, 0, bottom);
      gradient.addColorStop(0, "#66dbc12a");
      gradient.addColorStop(1, "#66dbc100");
      ctx.fillStyle = gradient;
      ctx.fill();
    }
    ctx.restore();

    const last = rows[rows.length - 1];
    const lastY = y(last[4]);
    ctx.setLineDash([3, 4]);
    ctx.strokeStyle = "#66dbc16b";
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(left, lastY);
    ctx.lineTo(right, lastY);
    ctx.stroke();
    ctx.setLineDash([]);
    ctx.fillStyle = "#284b44";
    ctx.fillRect(right + 3, lastY - 9, 72, 18);
    ctx.fillStyle = UP;
    ctx.fillText(last[4].toFixed(2), right + 8, lastY + 3);
    this.canvas.setAttribute("aria-label", `${rows.length} price bars; last close ${last[4].toFixed(2)}; range ${low.toFixed(2)}–${high.toFixed(2)} USD`);

    if (this.pointer !== null && this.pointer >= left && this.pointer <= right) {
      const row = rows.reduce((nearest, item) => Math.abs(x(item[0]) - this.pointer) < Math.abs(x(nearest[0]) - this.pointer) ? item : nearest);
      ctx.strokeStyle = "#8b9aa799";
      ctx.setLineDash([3, 3]);
      ctx.beginPath();
      ctx.moveTo(x(row[0] + this.interval / 2), top);
      ctx.lineTo(x(row[0] + this.interval / 2), volumeBottom);
      ctx.stroke();
      ctx.setLineDash([]);
      this.tooltip.textContent = `${clock(row[0])} UTC  O ${row[1].toFixed(2)}  H ${row[2].toFixed(2)}  L ${row[3].toFixed(2)}  C ${row[4].toFixed(2)}`;
      this.tooltip.hidden = false;
    }
  }
}
