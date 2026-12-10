/* global window, document, navigator */
(function () {
  "use strict";

  const NS = "http://www.w3.org/2000/svg";
  const MIN_ZOOM = 1;
  const MAX_ZOOM = 1e9;

  function svgEl(name, attrs) {
    const el = document.createElementNS(NS, name);
    for (const [key, value] of Object.entries(attrs || {})) {
      el.setAttribute(key, String(value));
    }
    return el;
  }

  function clamp(value, low, high) {
    return Math.max(low, Math.min(high, value));
  }

  function shortAddress(address) {
    if (!address || address.length <= 18) return address || "";
    return `${address.slice(0, 10)}…${address.slice(-8)}`;
  }

  function escapeHtml(value) {
    return String(value ?? "").replace(/[&<>"']/g, (ch) => ({
      "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
    })[ch]);
  }

  // Strip trailing hex zeros; the lower bits are unknowable from float-precision input.
  function hexStrip(hex) {
    return hex.replace(/0+$/, '') || '0';
  }

  function coordsToAddress(x, y) {
    var xBig = BigInt(Math.floor(clamp(x, 0, 0.9999999999) * (2 ** 53))) << 75n;
    var yBig = BigInt(Math.floor(clamp(y, 0, 0.9999999999) * (2 ** 53))) << 75n;
    var result = 0n;
    for (var i = 0; i < 128; i++) {
      result |= ((xBig >> BigInt(127 - i)) & 1n) << BigInt(255 - i * 2);
      result |= ((yBig >> BigInt(127 - i)) & 1n) << BigInt(254 - i * 2);
    }
    return result.toString(16).padStart(64, '0');
  }

  function TrailMap(options) {
    this.svg = options.svg;
    this.stage = options.stage;
    this.tooltip = options.tooltip;
    this.coords = options.coords || null;
    this.empty = options.empty;
    this.emptyText = this.empty.textContent;
    this.error = options.error;
    this.center = { x: 0.5, y: 0.5 };
    this.zoom = 1;
    this.data = { jobbies: [], xophi: null, error: null, checking: true };
    this.addresses = new Set();
    this.pointers = new Map();
    this.panStart = null;
    this.pinchStart = null;
    this.hideTimer = null;
    this.constituentCache = {};  // address → DatamapResponse
    this.hoveredAddress = null;
    this.bind();
    this.render();
  }

  TrailMap.prototype.bind = function () {
    this.svg.addEventListener("wheel", (event) => this.onWheel(event), { passive: false });
    this.svg.addEventListener("pointerdown", (event) => this.onPointerDown(event));
    this.svg.addEventListener("pointermove", (event) => this.onPointerMove(event));
    this.svg.addEventListener("pointerup", (event) => this.onPointerUp(event));
    this.svg.addEventListener("pointercancel", (event) => this.onPointerUp(event));
    this.svg.addEventListener("dblclick", (event) => this.onDoubleClick(event));
    this.tooltip.addEventListener("mouseenter", () => this.cancelHide());
    this.tooltip.addEventListener("mouseleave", () => this.scheduleHide());
    this.tooltip.addEventListener("click", (event) => {
      const target = event.target.closest("[data-copy-address]");
      if (!target) return;
      const address = target.getAttribute("data-copy-address");
      if (address && navigator.clipboard) {
        navigator.clipboard.writeText(address).then(() => {
          target.textContent = "copied!";
          setTimeout(() => { target.textContent = shortAddress(address); }, 900);
        }).catch(() => {});
      }
    });
    window.addEventListener("resize", () => this.applyViewBox());
    this.svg.addEventListener("mousemove", (event) => this.onMouseMove(event));
    this.svg.addEventListener("mouseleave", () => this.onMouseLeave());
  };

  TrailMap.prototype.applyViewBox = function () {
    const width = 1 / this.zoom;
    const height = 1 / this.zoom;
    this.svg.setAttribute(
      "viewBox",
      `${this.center.x - width / 2} ${this.center.y - height / 2} ${width} ${height}`,
    );
  };

  TrailMap.prototype.screenToWorld = function (clientX, clientY) {
    const matrix = this.svg.getScreenCTM();
    if (!matrix) return { x: this.center.x, y: this.center.y };
    const point = this.svg.createSVGPoint();
    point.x = clientX;
    point.y = clientY;
    const world = point.matrixTransform(matrix.inverse());
    return { x: world.x, y: world.y };
  };

  TrailMap.prototype.zoomAt = function (clientX, clientY, factor) {
    const oldZoom = this.zoom;
    const nextZoom = clamp(oldZoom * factor, MIN_ZOOM, MAX_ZOOM);
    if (nextZoom === oldZoom) return;
    const world = this.screenToWorld(clientX, clientY);
    const ratio = oldZoom / nextZoom;
    this.center.x = world.x - (world.x - this.center.x) * ratio;
    this.center.y = world.y - (world.y - this.center.y) * ratio;
    this.zoom = nextZoom;
    this.clampCenter();
    this.applyViewBox();
    this.render();
  };

  TrailMap.prototype.clampCenter = function () {
    const half = 0.5 / this.zoom;
    this.center.x = clamp(this.center.x, half, 1 - half);
    this.center.y = clamp(this.center.y, half, 1 - half);
  };

  TrailMap.prototype.onWheel = function (event) {
    event.preventDefault();
    this.zoomAt(event.clientX, event.clientY, event.deltaY < 0 ? 1.2 : 1 / 1.2);
  };

  TrailMap.prototype.onDoubleClick = function (event) {
    event.preventDefault();
    this.zoomAt(event.clientX, event.clientY, 3);
  };

  TrailMap.prototype.onPointerDown = function (event) {
    if (event.button !== 0 && event.pointerType === "mouse") return;
    this.svg.setPointerCapture(event.pointerId);
    this.pointers.set(event.pointerId, { x: event.clientX, y: event.clientY });
    if (this.pointers.size === 1) {
      this.panStart = {
        x: event.clientX,
        y: event.clientY,
        cx: this.center.x,
        cy: this.center.y,
      };
      this.svg.classList.add("dragging");
    } else if (this.pointers.size === 2) {
      const [a, b] = [...this.pointers.values()];
      this.pinchStart = {
        distance: Math.hypot(a.x - b.x, a.y - b.y),
        zoom: this.zoom,
      };
      this.panStart = null;
    }
  };

  TrailMap.prototype.onPointerMove = function (event) {
    if (!this.pointers.has(event.pointerId)) return;
    this.pointers.set(event.pointerId, { x: event.clientX, y: event.clientY });

    if (this.pointers.size === 2 && this.pinchStart) {
      const [a, b] = [...this.pointers.values()];
      const distance = Math.max(1, Math.hypot(a.x - b.x, a.y - b.y));
      const midX = (a.x + b.x) / 2;
      const midY = (a.y + b.y) / 2;
      const world = this.screenToWorld(midX, midY);
      const nextZoom = clamp(
        this.pinchStart.zoom * (distance / Math.max(1, this.pinchStart.distance)),
        MIN_ZOOM,
        MAX_ZOOM,
      );
      const ratio = this.zoom / nextZoom;
      this.center.x = world.x - (world.x - this.center.x) * ratio;
      this.center.y = world.y - (world.y - this.center.y) * ratio;
      this.zoom = nextZoom;
      this.clampCenter();
      this.applyViewBox();
      this.render();
      return;
    }

    if (this.panStart && this.pointers.size === 1) {
      const matrix = this.svg.getScreenCTM();
      const scale = matrix && matrix.a ? Math.abs(matrix.a) : 1;
      this.center.x = this.panStart.cx - (event.clientX - this.panStart.x) / scale;
      this.center.y = this.panStart.cy - (event.clientY - this.panStart.y) / scale;
      this.clampCenter();
      this.applyViewBox();
      this.render();
    }
  };

  TrailMap.prototype.onPointerUp = function (event) {
    this.pointers.delete(event.pointerId);
    if (this.pointers.size === 0) {
      this.panStart = null;
      this.pinchStart = null;
      this.svg.classList.remove("dragging");
    } else if (this.pointers.size === 1) {
      const remaining = [...this.pointers.values()][0];
      this.panStart = {
        x: remaining.x,
        y: remaining.y,
        cx: this.center.x,
        cy: this.center.y,
      };
      this.pinchStart = null;
    }
  };

  TrailMap.prototype.reset = function () {
    this.center = { x: 0.5, y: 0.5 };
    this.zoom = 1;
    this.applyViewBox();
    this.render();
  };

  TrailMap.prototype.setData = function (data) {
    const incoming = Array.isArray(data?.jobbies) ? data.jobbies : [];
    const oldAddresses = this.addresses;
    this.data = {
      jobbies: incoming,
      xophi: data?.xophi || null,
      error: data?.error || null,
      checking: Boolean(data?.checking),
    };
    this.addresses = new Set(incoming.map((jobbie) => jobbie.address));
    this.render(oldAddresses);
  };

  TrailMap.prototype.showTooltip = function (jobbie, circle) {
    this.cancelHide();
    const rect = circle.getBoundingClientRect();
    const stageRect = this.stage.getBoundingClientRect();
    const hc = jobbie.hex_coords || [];
    this.tooltip.innerHTML = `
      <h3>Jobbie #${escapeHtml(jobbie.number)} · ${escapeHtml(jobbie.snack)}</h3>
      <p class="tooltip-address" data-copy-address="${escapeHtml(jobbie.address)}"
         title="Click to copy">addr: ${escapeHtml(jobbie.address)}</p>
      <p class="tooltip-meta">x: ${escapeHtml(hexStrip(hc[0] || '0'))}, y: ${escapeHtml(hexStrip(hc[1] || '0'))}</p>
      <p class="tooltip-meta">${escapeHtml(jobbie.timestamp || "unknown time")}</p>
      <p class="tooltip-meta">feeder: ${escapeHtml(jobbie.feeder)}</p>
      <p class="tooltip-tale">${escapeHtml(jobbie.tale_preview || "")}</p>`;
    this.tooltip.hidden = false;
    const width = this.tooltip.offsetWidth || 300;
    const height = this.tooltip.offsetHeight || 140;
    let left = rect.left - stageRect.left + rect.width / 2 + 14;
    let top = rect.top - stageRect.top - height / 2;
    if (left + width > stageRect.width - 8) left = rect.left - stageRect.left - width - 14;
    left = clamp(left, 8, Math.max(8, stageRect.width - width - 8));
    top = clamp(top, 8, Math.max(8, stageRect.height - height - 8));
    this.tooltip.style.left = `${left}px`;
    this.tooltip.style.top = `${top}px`;
  };

  TrailMap.prototype.scheduleHide = function () {
    this.cancelHide();
    this.hideTimer = setTimeout(() => { this.tooltip.hidden = true; }, 140);
  };

  TrailMap.prototype.cancelHide = function () {
    if (this.hideTimer) {
      clearTimeout(this.hideTimer);
      this.hideTimer = null;
    }
  };

  TrailMap.prototype.onMouseMove = function (event) {
    if (!this.coords) return;
    const world = this.screenToWorld(event.clientX, event.clientY);
    const dataX = world.x;
    const dataY = 1 - world.y;
    if (dataX < 0 || dataX > 1 || dataY < 0 || dataY > 1) {
      this.coords.hidden = true;
      return;
    }
    const xBig = BigInt(Math.floor(clamp(dataX, 0, 0.9999999999) * (2 ** 53))) << 75n;
    const yBig = BigInt(Math.floor(clamp(dataY, 0, 0.9999999999) * (2 ** 53))) << 75n;
    const xHex = hexStrip(xBig.toString(16).padStart(32, '0'));
    const yHex = hexStrip(yBig.toString(16).padStart(32, '0'));
    this.coords.textContent = `x: ${xHex}  y: ${yHex}`;
    this.coords.hidden = false;
  };

  TrailMap.prototype.onMouseLeave = function () {
    if (this.coords) this.coords.hidden = true;
  };
  TrailMap.prototype.fetchConstituents = function (jobbie) {
    this.hoveredAddress = jobbie.address;
    if (this.constituentCache[jobbie.address]) {
      this.renderConstituents(jobbie);
      return;
    }
    fetch("/api/trail/datamap?address=" + encodeURIComponent(jobbie.address))
      .then((response) => {
        if (!response.ok) throw new Error("constituents unavailable");
        return response.json();
      })
      .then((data) => {
        this.constituentCache[jobbie.address] = data;
        if (this.hoveredAddress === jobbie.address) this.renderConstituents(jobbie);
      })
      .catch(() => {});
  };

  TrailMap.prototype.renderConstituents = function (jobbie) {
    this.svg.querySelectorAll(".constituent-group").forEach((group) => group.remove());
    const data = this.constituentCache[jobbie.address];
    if (!data || !jobbie.coords) return;

    const scale = Math.max(1, Math.min(this.svg.clientWidth || 1, this.svg.clientHeight || 1)) * this.zoom;
    const unit = 1 / scale;
    const radius = 8 * unit;
    const stroke = 1.4 * unit;
    const [jx, jy] = [jobbie.coords[0], 1 - jobbie.coords[1]];
    const group = svgEl("g", { class: "constituent-group" });
    const addConnection = (chunk) => {
      if (!chunk.coords) return;
      const [px, py] = [chunk.coords[0], 1 - chunk.coords[1]];
      group.appendChild(svgEl("line", {
        x1: jx,
        y1: jy,
        x2: px,
        y2: py,
        class: "constituent-line",
        "stroke-width": stroke,
      }));
    };

    for (const chunk of data.content || []) {
      if (!chunk.coords) continue;
      addConnection(chunk);
      const [px, py] = [chunk.coords[0], 1 - chunk.coords[1]];
      group.appendChild(svgEl("path", {
        d: "M 0,-1 L 1,0 L 0,1 L -1,0 Z",
        transform: `translate(${px},${py}) scale(${radius * 0.65})`,
        class: "constituent-chunk",
        "stroke-width": (1.5 * unit) / (radius * 0.65),
      }));
    }

    for (const chunk of data.datamap_chunks || []) {
      if (!chunk.coords) continue;
      addConnection(chunk);
      const [px, py] = [chunk.coords[0], 1 - chunk.coords[1]];
      const r = radius * 0.8;
      group.appendChild(svgEl("rect", {
        x: px - r,
        y: py - r,
        width: r * 2,
        height: r * 2,
        class: "constituent-datamap-chunk",
        "stroke-width": 1.5 * unit,
      }));
    }
    if (data.pointer && data.pointer.coords) {
      const [px, py] = [data.pointer.coords[0], 1 - data.pointer.coords[1]];
      addConnection(data.pointer);
      group.appendChild(svgEl("path", {
        d: "M 0,-1 L 0.866,0.5 L -0.866,0.5 Z",
        transform: `translate(${px},${py}) scale(${radius * 0.75})`,
        class: "constituent-pointer",
        "stroke-width": (1.5 * unit) / (radius * 0.75),
      }));
    }

    this.svg.appendChild(group);
  };

  TrailMap.prototype.hideConstituents = function () {
    this.hoveredAddress = null;
    this.svg.querySelectorAll(".constituent-group").forEach((group) => group.remove());
  };

  TrailMap.prototype.showXophiTooltip = function (xophiData, element) {
    this.cancelHide();
    const rect = element.getBoundingClientRect();
    const stageRect = this.stage.getBoundingClientRect();
    const hc = xophiData.hex_coords || [];
    this.tooltip.innerHTML = `
      <h3>x0phi</h3>
      <p class="tooltip-address" data-copy-address="${escapeHtml(xophiData.agent_id)}"
         title="Click to copy">x0x identity: ${escapeHtml(xophiData.agent_id)}</p>
      <p class="tooltip-meta">x: ${escapeHtml(hexStrip(hc[0] || '0'))}, y: ${escapeHtml(hexStrip(hc[1] || '0'))}</p>`;
    this.tooltip.hidden = false;
    const width = this.tooltip.offsetWidth || 260;
    const height = this.tooltip.offsetHeight || 100;
    let left = rect.left - stageRect.left + rect.width / 2 + 14;
    let top = rect.top - stageRect.top - height / 2;
    if (left + width > stageRect.width - 8) left = rect.left - stageRect.left - width - 14;
    left = clamp(left, 8, Math.max(8, stageRect.width - width - 8));
    top = clamp(top, 8, Math.max(8, stageRect.height - height - 8));
    this.tooltip.style.left = `${left}px`;
    this.tooltip.style.top = `${top}px`;
  };

  TrailMap.prototype.render = function (oldAddresses) {
    this.applyViewBox();
    while (this.svg.firstChild) this.svg.removeChild(this.svg.firstChild);

    const scale = Math.max(1, Math.min(this.svg.clientWidth || 1, this.svg.clientHeight || 1)) * this.zoom;
    const unit = 1 / scale;
    const radius = 8 * unit;
    const stroke = 1.8 * unit;
    const fontSize = 12 * unit;

    // Explicit SVG lines at fixed Morton-aligned spacing — no <pattern>, no
    // rasterisation tile. Only lines inside the current viewport are drawn.
    // Fixed spacing means cells grow naturally as you zoom in (standard map feel).
    const half = 0.5 / this.zoom;
    const vl = this.center.x - half, vr = this.center.x + half;
    const vt = this.center.y - half, vb = this.center.y + half;
    const spacing = 0.125; // 1/8 — matches original Morton-grid appearance
    const gridStroke = unit * 0.7;
    const grid = svgEl("g", { opacity: 0.45 });
    for (let x = Math.ceil(vl / spacing) * spacing; x <= vr; x += spacing) {
      grid.appendChild(svgEl("line", {
        x1: x, y1: vt, x2: x, y2: vb,
        stroke: "#373754", "stroke-width": gridStroke,
      }));
    }
    for (let y = Math.ceil(vt / spacing) * spacing; y <= vb; y += spacing) {
      grid.appendChild(svgEl("line", {
        x1: vl, y1: y, x2: vr, y2: y,
        stroke: "#373754", "stroke-width": gridStroke,
      }));
    }
    this.svg.appendChild(grid);
    this.svg.appendChild(svgEl("rect", {
      x: 0, y: 0, width: 1, height: 1,
      fill: "none", stroke: "#373754", "stroke-width": unit * 0.7, opacity: 0.45,
    }));

    const jobbies = this.data.jobbies;
    const byAddress = new Map(jobbies.map((jobbie) => [jobbie.address, jobbie]));
    const lines = svgEl("g", { class: "trail-lines" });
    for (const jobbie of jobbies) {
      if (!jobbie.coords || !Array.isArray(jobbie.previous_addresses)) continue;
      const merge = jobbie.previous_addresses.length > 1;
      for (const previousAddress of jobbie.previous_addresses) {
        const previous = byAddress.get(previousAddress);
        if (previous && previous.coords) {
          // Both ends present: solid (or dashed for merge) link.
          lines.appendChild(svgEl("line", {
            x1: jobbie.coords[0],
            y1: 1 - jobbie.coords[1],
            x2: previous.coords[0],
            y2: 1 - previous.coords[1],
            class: merge ? "trail-link trail-link-merge" : "trail-link",
            "stroke-width": stroke,
            "stroke-linecap": "round",
            "stroke-dasharray": merge ? `${stroke * 4} ${stroke * 3}` : "none",
          }));
        } else {
          // Parent not in trail (broken chain): draw a dashed line to the
          // centroid of the other jobbies to visually connect the trail.
          const others = jobbies.filter(j => j.address !== jobbie.address && j.coords);
          let x2, y2;
          if (others.length > 0) {
            x2 = others.reduce((s, j) => s + j.coords[0], 0) / others.length;
            y2 = others.reduce((s, j) => s + (1 - j.coords[1]), 0) / others.length;
          } else {
            x2 = jobbie.coords[0];
            y2 = 1 - jobbie.coords[1] - radius * 6;
          }
          lines.appendChild(svgEl("line", {
            x1: jobbie.coords[0],
            y1: 1 - jobbie.coords[1],
            x2,
            y2,
            class: "trail-link trail-link-broken",
            "stroke-width": stroke,
            "stroke-linecap": "round",
            "stroke-dasharray": `${stroke * 2} ${stroke * 2}`,
          }));
        }
      }
    }
    this.svg.appendChild(lines);

    const points = svgEl("g", { class: "trail-points" });
    const numbers = jobbies.map((jobbie) => Number(jobbie.number) || 0);
    const minNumber = numbers.length ? Math.min(...numbers) : 0;
    const maxNumber = numbers.length ? Math.max(...numbers) : 1;
    const span = Math.max(1, maxNumber - minNumber);
    const labelled = this.zoom > 5;

    jobbies.forEach((jobbie, index) => {
      if (!jobbie.coords) return;
      const t = (Number(jobbie.number || 0) - minNumber) / span;
      // oldest (t=0) → green (hue 152 = --success), newest (t=1) → purple (hue 282 = --accent)
      const hue = 152 + (282 - 152) * t;
      const color = `hsl(${hue} 78% ${58 + 6 * (1 - t)}%)`;
      const group = svgEl("g", { class: "trail-jobbie" });
      const [px, py] = [jobbie.coords[0], 1 - jobbie.coords[1]];
      const poo = svgEl("path", {
        d: "M 0.863 -0.711c 0.02 -0.088 0.013 -0.181 -0.025 -0.275 -0.038 -0.09 -0.103 -0.162 -0.182 -0.21 0.018 -0.066 0.013 -0.137 -0.018 -0.208 -0.047 -0.107 -0.148 -0.178 -0.262 -0.198 0.014 -0.032 0.018 -0.072 0.002 -0.12 -0.056 -0.167 -0.278 -0.056 -0.444 -0.278 -0.136 0.081 -0.165 0.202 -0.16 0.305 -0.134 0.023 -0.211 0.052 -0.211 0.052v 0c -0.076 0.031 -0.129 0.105 -0.129 0.191 0 0.049 0.018 0.093 0.046 0.128l -0.038 0.014 0 0c -0.129 0.048 -0.221 0.165 -0.221 0.302 0 0.058 0.017 0.113 0.046 0.16C -0.89 -0.776 -1 -0.623 -1 -0.444c 0 0.245 0.205 0.444 0.458 0.444 0.182 0 0.364 -0.039 0.53 -0.092C 0.112 -0.035 0.304 0 0.593 0 0.818 0 1 -0.182 1 -0.407c 0 -0.121 -0.053 -0.229 -0.137 -0.304z",
        transform: `translate(${px},${py}) scale(${radius * 2})`,
        fill: color,
        stroke: "#141426",
        "stroke-width": Math.max(0.0002, 1.5 * unit),
        "vector-effect": "non-scaling-stroke",
      });
      if (oldAddresses && !oldAddresses.has(jobbie.address)) {
        group.classList.add("new");
      }
      group.appendChild(poo);
      if (labelled) {
        const label = svgEl("text", {
          x: jobbie.coords[0] + radius * 1.8,
          y: 1 - jobbie.coords[1] - radius * 3.8,
          class: "trail-label",
          "font-size": fontSize,
        });
        label.textContent = `#${jobbie.number}`;
        group.appendChild(label);
      }
      group.addEventListener("mouseenter", () => {
        if (this.coords) this.coords.hidden = true;
        this.showTooltip(jobbie, poo);
        this.fetchConstituents(jobbie);
      });
      group.addEventListener("mouseleave", () => {
        this.scheduleHide();
        this.hideConstituents();
      });
      points.appendChild(group);
    });
    this.svg.appendChild(points);

    if (this.data.xophi?.coords) {
      const [x, y] = this.data.xophi.coords;
      const marker = svgEl("g", { class: "xophi-marker" });
      marker.appendChild(svgEl("circle", {
        cx: x,
        cy: 1 - y,
        r: radius * 1.7,
        class: "xophi-pulse",
      }));
      const face = svgEl("text", {
        x,
        y: 1 - y - radius * 1.7,
        class: "xophi-face",
        "font-size": fontSize * 1.15,
        "text-anchor": "middle",
      });
      face.textContent = "( x 0 x )";
      marker.appendChild(face);
      const tag = svgEl("text", {
        x,
        y: 1 - y + radius * 2.8,
        class: "trail-label",
        "font-size": fontSize * .85,
        "text-anchor": "middle",
        fill: "#c471ed",
      });
      tag.textContent = "x0phi";
      marker.appendChild(tag);
      marker.addEventListener("mouseenter", () => { if (this.coords) this.coords.hidden = true; this.showXophiTooltip(this.data.xophi, marker); });
      marker.addEventListener("mouseleave", () => { this.scheduleHide(); });
      this.svg.appendChild(marker);
    }

    if (this.hoveredAddress && this.constituentCache[this.hoveredAddress]) {
      const hovered = jobbies.find((jobbie) => jobbie.address === this.hoveredAddress);
      if (hovered) this.renderConstituents(hovered);
    }

    const hasJobs = jobbies.length > 0;
    this.empty.hidden = hasJobs;
    this.empty.textContent = !hasJobs && this.data.checking
      ? "Checking the trail index for jobbies…"
      : this.emptyText;
    this.error.hidden = !this.data.error;
    this.error.textContent = this.data.error || "";
  };

  window.TrailMap = TrailMap;
})();