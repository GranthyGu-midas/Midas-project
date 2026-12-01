const signed = value => `${value >= 0 ? "+" : ""}${value.toFixed(4)}`;
const clock = value => new Date(value).toISOString().slice(11, 19);

// Carry the last confirmed valuation through missing samples for display only.
// The fourth field distinguishes real marks from held values; the CSV is unchanged.
export function valuationSeries(points) {
  const series = [];
  for (const point of points) {
    const previous = series[series.length - 1];
    const valid = Number.isFinite(point[1]) && Number.isFinite(point[2]);
    if (!valid && !previous) continue;
    const time = Math.max(point[0], previous ? previous[0] : point[0]);
    series.push(valid ? [time, point[1], point[2], true]
      : [time, previous[1], previous[2], false]);
  }
  return series;
}

export class PnlChart {
  constructor(element) {
    this.canvas = element.querySelector("canvas");
    this.empty = element.querySelector(".chart-empty");
    this.tooltip = element.querySelector(".chart-tooltip");
    this.points = [];
    this.dataset = null;
    this.pointer = null;
    this.resize = new ResizeObserver(() => this.draw());
    this.resize.observe(this.canvas);
    this.canvas.addEventListener("pointermove", event => {
      this.pointer = event.clientX - this.canvas.getBoundingClientRect().left;
      this.draw();
    });
    this.canvas.addEventListener("pointerleave", () => {
      this.pointer = null;
      this.tooltip.hidden = true;
      this.draw();
    });
  }

  update(points, dataset) {
    this.points = valuationSeries(points);
    this.dataset = dataset;
    this.empty.hidden = this.points.length > 0;
    this.tooltip.hidden = true;
    this.draw();
  }

  draw() {
    const width = this.canvas.clientWidth;
    const height = this.canvas.clientHeight;
    if (!width || !height || !this.dataset) return;
    const ratio = window.devicePixelRatio || 1;
    this.canvas.width = Math.round(width * ratio);
    this.canvas.height = Math.round(height * ratio);
    const context = this.canvas.getContext("2d");
    context.scale(ratio, ratio);
    const valid = this.points.filter(point => point[3]);
    const values = this.points.flatMap(point => point.slice(1, 3));
    const low = Math.min(0, ...values);
    const high = Math.max(0, ...values);
    const margin = Math.max((high - low) * .15, .01);
    const left = width < 500 ? 62 : 80;
    const right = width - 22;
    const top = 20;
    const bottom = height - 34;
    const start = this.points.length ? this.points[0][0] : this.dataset.start_ms;
    const end = Math.max(start + 1000, this.points.length ? this.points[this.points.length - 1][0] : start + 10000);
    const x = time => left + (time - start) / (end - start) * (right - left);
    const y = value => top + (high + margin - value) / (high - low + 2 * margin) * (bottom - top);
    context.font = '11px Consolas, "Liberation Mono", monospace';
    context.lineWidth = 1;
    for (let index = 0; index <= 4; ++index) {
      const value = high + margin - (high - low + 2 * margin) * index / 4;
      const position = y(value);
      context.strokeStyle = "#23303a";
      context.beginPath();
      context.moveTo(left, position);
      context.lineTo(right, position);
      context.stroke();
      context.fillStyle = "#8b9aa7";
      context.textAlign = "right";
      context.fillText(value.toFixed(Math.abs(high - low) < 1 ? 4 : 2), left - 9, position + 4);
    }
    context.setLineDash([4, 4]);
    context.strokeStyle = "#8195a4";
    context.beginPath();
    context.moveTo(left, y(0));
    context.lineTo(right, y(0));
    context.stroke();
    context.setLineDash([]);
    for (let index = 0; index <= 2; ++index) {
      const value = start + (end - start) * index / 2;
      context.fillStyle = "#8b9aa7";
      context.textAlign = index === 0 ? "left" : index === 2 ? "right" : "center";
      context.fillText(clock(value), x(value), height - 10);
    }
    for (const [column, color, dash] of [[2, "#879caf", [4, 4]], [1, "#66dbc1", []]]) {
      context.lineWidth = column === 1 ? 2 : 1;
      let held = null;
      for (let index = 1; index < this.points.length; ++index) {
        const previous = this.points[index - 1];
        const point = this.points[index];
        const missing = !previous[3] || !point[3];
        if (held !== missing) {
          if (held !== null) context.stroke();
          context.strokeStyle = missing && column === 1 ? "#e9ba6b" : color;
          context.setLineDash(missing ? [3, 3] : dash);
          context.beginPath();
          context.moveTo(x(previous[0]), y(previous[column]));
          held = missing;
        }
        // Hold through the unavailable interval, then catch up at the next mark.
        // Do not interpolate an unknown valuation backwards across an outage.
        if (missing) context.lineTo(x(point[0]), y(previous[column]));
        context.lineTo(x(point[0]), y(point[column]));
      }
      if (held !== null) context.stroke();
      context.setLineDash([]);
    }
    if (this.points.length) {
      const last = this.points[this.points.length - 1];
      context.fillStyle = !last[3] ? "#e9ba6b" : last[1] < 0 ? "#ef8393" : "#66dbc1";
      context.beginPath();
      context.arc(x(last[0]), y(last[1]), 3, 0, Math.PI * 2);
      context.fill();
      this.canvas.setAttribute("aria-label", `Strategy PnL, ${valid.length} samples, net ${signed(last[1])} USD${last[3] ? "" : ", last confirmed valuation"}`);
      if (this.pointer !== null) {
        const time = start + (this.pointer - left) / (right - left) * (end - start);
        let nearest = this.points.reduce((best, point) => Math.abs(point[0] - time) < Math.abs(best[0] - time) ? point : best);
        // Hovering inside a held interval must not expose its future recovery mark.
        for (let index = 1; index < this.points.length; ++index) {
          const previous = this.points[index - 1];
          const point = this.points[index];
          if (previous[0] <= time && time < point[0] && (!previous[3] || !point[3])) {
            nearest = [time, previous[1], previous[2], false];
            break;
          }
        }
        this.tooltip.textContent = `${clock(nearest[0])} UTC · 净盈亏 ${signed(nearest[1])} USD · 持有基准 ${signed(nearest[2])} USD${nearest[3] ? "" : " · 行情或账户待确认，沿用最后有效估值"}`;
        this.tooltip.hidden = false;
      }
    } else {
      this.tooltip.hidden = true;
      this.canvas.setAttribute("aria-label", "Strategy PnL chart, waiting for the first valuation");
    }
  }
}
