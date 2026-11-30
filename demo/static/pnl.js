const signed = value => `${value >= 0 ? "+" : ""}${value.toFixed(4)}`;
const clock = value => new Date(value).toISOString().slice(11, 19);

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
    this.points = points;
    this.dataset = dataset;
    this.empty.hidden = points.some(point => point[1] !== null);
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
    const valid = this.points.filter(point => point[1] !== null);
    const values = valid.flatMap(point => point.slice(1));
    const low = Math.min(0, ...values);
    const high = Math.max(0, ...values);
    const margin = Math.max((high - low) * .15, .01);
    const left = width < 500 ? 62 : 80;
    const right = width - 22;
    const top = 20;
    const bottom = height - 34;
    const start = valid.length ? valid[0][0] : this.dataset.start_ms;
    const end = Math.max(start + 1000, valid.length ? valid[valid.length - 1][0] : start + 10000);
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
      context.strokeStyle = color;
      context.lineWidth = column === 1 ? 2 : 1;
      context.setLineDash(dash);
      context.beginPath();
      let connected = false;
      for (const point of this.points) {
        if (point[column] === null) {
          connected = false;
          continue;
        }
        if (connected) context.lineTo(x(point[0]), y(point[column]));
        else context.moveTo(x(point[0]), y(point[column]));
        connected = true;
      }
      context.stroke();
      context.setLineDash([]);
    }
    if (valid.length) {
      const last = valid[valid.length - 1];
      context.fillStyle = last[1] < 0 ? "#ef8393" : "#66dbc1";
      context.beginPath();
      context.arc(x(last[0]), y(last[1]), 3, 0, Math.PI * 2);
      context.fill();
      this.canvas.setAttribute("aria-label", `Strategy PnL, ${valid.length} samples, net ${signed(last[1])} USD`);
      if (this.pointer !== null) {
        const nearest = valid.reduce((best, point) => Math.abs(x(point[0]) - this.pointer) < Math.abs(x(best[0]) - this.pointer) ? point : best);
        this.tooltip.textContent = `${clock(nearest[0])} UTC · 净盈亏 ${signed(nearest[1])} USD · 持有基准 ${signed(nearest[2])} USD`;
        this.tooltip.hidden = false;
      }
    }
  }
}
