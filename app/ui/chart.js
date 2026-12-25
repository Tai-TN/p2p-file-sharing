/* Biểu đồ tốc độ tải / upload 5 phút gần nhất, vẽ bằng Canvas 2D. Cần common.js nạp trước. */
"use strict";

const CHART_SPAN_MS = 5 * 60 * 1000;
const CHART_GAP_MS = 90 * 1000;   // Mất dữ liệu lâu hơn mức này (máy ngủ) thì ngắt đường, không nối qua
const CHART_MIN_SCALE = 10 * 1024; // Trục dọc tối thiểu 10 KB/s để dao động nhỏ không bị phóng to
const CHART_PAD = { top: 8, right: 10, bottom: 20, left: 74 };

/* Lịch sử tốc độ theo khóa: "total" cho cả app, info_hash cho từng file. */
class SpeedHistory {
  constructor() { this.series = new Map(); }

  add(key, time, down, up) {
    if (!this.series.has(key)) this.series.set(key, []);
    const points = this.series.get(key);
    points.push({ time, down, up });
    while (points[0].time < time - CHART_SPAN_MS) points.shift();
  }

  get(key) { return this.series.get(key) || []; }

  /* Quên các file đã gỡ khỏi danh sách. */
  keepOnly(keys) {
    for (const key of this.series.keys()) if (!keys.has(key)) this.series.delete(key);
  }
}

/* Làm tròn đỉnh trục lên 1, 2, 5, 10… theo đơn vị KB/MB/GB để nhãn dễ đọc. */
function niceScale(value) {
  value = Math.max(value, CHART_MIN_SCALE);
  for (let unit = 1024; ; unit *= 1024) {
    for (const step of [1, 2, 5, 10, 20, 50, 100, 200, 500]) {
      if (step * unit >= value) return step * unit;
    }
  }
}

class SpeedChart {
  constructor(root, options = {}) {
    this.root = root;
    this.single = Boolean(options.single);
    this.downLabel = options.downLabel || "Tải";
    this.upLabel = options.upLabel || "Upload";
    this.points = [];
    this.now = 0;
    this.hoverX = null;
    root.innerHTML = `
      <div class="card-head">
        <div class="card-title"><span class="chart-title"></span></div>
        <div class="chart-legend small sec">
          <span><i class="line-key down"></i>${esc(this.downLabel)} <b class="chart-down"></b></span>
          ${this.single ? "" : `<span><i class="line-key up"></i>${esc(this.upLabel)} <b class="chart-up"></b></span>`}
        </div>
      </div>
      <div class="chart-plot"><canvas role="img"></canvas><div class="chart-tip hidden"></div></div>`;
    this.canvas = root.querySelector("canvas");
    this.tip = root.querySelector(".chart-tip");
    this.canvas.addEventListener("pointermove", (e) => { this.hoverX = e.offsetX; this.draw(); });
    this.canvas.addEventListener("pointerleave", () => { this.hoverX = null; this.draw(); });
  }

  update(title, points, now) {
    this.points = points;
    this.now = now;
    const last = points[points.length - 1] || { down: 0, up: 0 };
    const titleEl = this.root.querySelector(".chart-title");
    titleEl.textContent = title;
    titleEl.title = title;
    this.root.querySelector(".chart-down").textContent = fmtRate(last.down);
    const upEl = this.root.querySelector(".chart-up");
    if (upEl) upEl.textContent = fmtRate(last.up);
    this.canvas.setAttribute("aria-label", this.single
      ? `${title}, 5 phút gần nhất. Hiện tại ${this.downLabel.toLowerCase()} ${fmtRate(last.down)}.`
      : `${title}, 5 phút gần nhất. Hiện tại ${this.downLabel.toLowerCase()} ${fmtRate(last.down)}, ${this.upLabel.toLowerCase()} ${fmtRate(last.up)}.`);
    this.draw();
  }

  draw() {
    const width = this.canvas.clientWidth, height = this.canvas.clientHeight;
    if (!width || !height) return; // Đang ở màn hình khác
    const ratio = window.devicePixelRatio || 1;
    this.canvas.width = Math.round(width * ratio);
    this.canvas.height = Math.round(height * ratio);
    const ctx = this.canvas.getContext("2d");
    ctx.scale(ratio, ratio);

    const css = getComputedStyle(this.root);
    const color = (name) => css.getPropertyValue(name).trim();
    const right = width - CHART_PAD.right, bottom = height - CHART_PAD.bottom;
    const top = niceScale(Math.max(0, ...this.points.map((p) => (this.single ? p.down : Math.max(p.down, p.up)))));
    const x = (time) => right - ((this.now - time) / CHART_SPAN_MS) * (right - CHART_PAD.left);
    const y = (rate) => bottom - (rate / top) * (bottom - CHART_PAD.top);

    ctx.font = `11px ${css.fontFamily}`;
    ctx.fillStyle = color("--text-2");
    ctx.lineWidth = 1;
    ctx.strokeStyle = color("--line");
    ctx.textAlign = "right";
    ctx.textBaseline = "middle";
    for (const rate of [0, top / 2, top]) {
      const lineY = Math.round(y(rate)) + 0.5;
      ctx.beginPath();
      ctx.moveTo(CHART_PAD.left, lineY);
      ctx.lineTo(right, lineY);
      ctx.stroke();
      ctx.fillText(fmtRate(rate), CHART_PAD.left - 8, lineY);
    }
    ctx.textBaseline = "alphabetic";
    for (let minute = 0; minute <= 5; minute++) {
      ctx.textAlign = minute === 0 ? "right" : minute === 5 ? "left" : "center";
      ctx.fillText(minute ? `−${minute} phút` : "bây giờ", x(this.now - minute * 60000), height - 4);
    }

    const hover = this.hoverPoint(x);
    if (hover) {
      ctx.strokeStyle = color("--line-strong");
      ctx.beginPath();
      ctx.moveTo(x(hover.time), CHART_PAD.top);
      ctx.lineTo(x(hover.time), bottom);
      ctx.stroke();
    }

    // Upload nét đứt, để phân biệt được cả khi không thấy rõ màu.
    if (!this.single) this.drawLine(ctx, x, y, "up", color("--ok-bar"), [6, 4]);
    this.drawLine(ctx, x, y, "down", color("--accent-bar"), []);
    if (hover) {
      const series = this.single ? [["down", "--accent-bar"]] : [["up", "--ok-bar"], ["down", "--accent-bar"]];
      for (const [field, name] of series) {
        ctx.beginPath();
        ctx.arc(x(hover.time), y(hover[field]), 4, 0, Math.PI * 2);
        ctx.fillStyle = color(name);
        ctx.fill();
        ctx.lineWidth = 2;
        ctx.strokeStyle = color("--bg");
        ctx.stroke();
      }
    }
    this.showTip(hover, x, width);
  }

  drawLine(ctx, x, y, field, stroke, dash) {
    ctx.save();
    ctx.lineWidth = 2;
    ctx.lineJoin = "round";
    ctx.strokeStyle = stroke;
    ctx.setLineDash(dash);
    ctx.beginPath();
    this.points.forEach((p, i) => {
      const connected = i > 0 && p.time - this.points[i - 1].time <= CHART_GAP_MS;
      if (connected) ctx.lineTo(x(p.time), y(p[field]));
      else ctx.moveTo(x(p.time), y(p[field]));
    });
    ctx.stroke();
    ctx.restore();
  }

  hoverPoint(x) {
    if (this.hoverX === null || !this.points.length) return null;
    const distance = (p) => Math.abs(x(p.time) - this.hoverX);
    return this.points.reduce((best, p) => (distance(p) < distance(best) ? p : best));
  }

  showTip(point, x, width) {
    this.tip.classList.toggle("hidden", !point);
    if (!point) return;
    this.tip.innerHTML = `<div class="tiny">${fmtClock(point.time / 1000)}</div>
      <div><i class="line-key down"></i>${esc(this.downLabel)} <b>${fmtRate(point.down)}</b></div>
      ${this.single ? "" : `<div><i class="line-key up"></i>${esc(this.upLabel)} <b>${fmtRate(point.up)}</b></div>`}`;
    const px = x(point.time);
    const flip = px + 12 + this.tip.offsetWidth > width;
    this.tip.style.left = `${flip ? px - 12 - this.tip.offsetWidth : px + 12}px`;
  }
}
