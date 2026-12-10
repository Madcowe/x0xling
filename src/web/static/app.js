/* global window, document, fetch, WebSocket, requestAnimationFrame, setTimeout, clearTimeout */
(function () {
  "use strict";

  const MAX_LOG_ENTRIES = 200;
  const state = {
    socket: null,
    reconnectDelay: 250,
    reconnectTimer: null,
    connected: false,
    snapshot: null,
    logSignature: "",
    trailMap: null,
    trailAddress: null,
    trailLoaded: false,
    trailLoading: false,
    trailData: null,
    trailPending: false,
    nmtbReady: false,
    nmtbConnecting: false,
    trailPollTimer: null,
    cost: null,
    pendingSnack: null,
    deps: null,
    setupBusy: false,
    setupMode: false,
    setupError: "",
  };

  const $ = (id) => document.getElementById(id);
  const elements = {
    connection: $("connection"),
    statusPill: $("status-pill"),
    xophiArt: $("xophi-art"),
    attentionPct: $("attention-pct"),
    attentionBar: $("attention-bar"),
    attentionTrack: document.querySelector(".attention-track"),
    jobbieCount: $("jobbie-count"),
    stateText: $("state-text"),
    hostAgent: $("host-agent"),
    latestAddress: $("latest-address"),
    digestion: $("digestion"),
    digestionBar: $("digestion-bar"),
    log: $("log"),
    emptyLog: $("empty-log"),
    logCount: $("log-count"),
    chatForm: $("chat-form"),
    chatInput: $("chat-input"),
    chatHint: $("chat-hint"),
    feedButtons: [...document.querySelectorAll("[data-snack]")],
    customFeedForm: $("custom-feed-form"),
    customSnack: $("custom-snack"),
    customFeedButton: $("custom-feed-button"),
    feedState: $("feed-state"),
    feedGuidance: $("feed-guidance"),
    lureSection: $("lure-section"),
    lureForm: $("lure-form"),
    lureInput: $("lure-input"),
    costText: $("cost-text"),
    walletMessage: $("wallet-message"),
    activityTab: $("tab-activity"),
    trailTab: $("tab-trail"),
    activityView: $("activity-view"),
    trailView: $("trail-view"),
    trailRefresh: $("trail-refresh"),
    trailReset: $("trail-reset"),
    setupOverlay: $("setup-overlay"),
    setupTitle: $("setup-title"),
    setupDeps: $("setup-deps"),
    setupError: $("setup-error"),
    setupContinue: $("setup-continue"),
    statusSummary: $("status-summary"),
    statusDrawer: $("status-drawer"),
    drawerDeps: $("drawer-deps"),
    feedDialog: $("feed-confirm-dialog"),
    feedDialogCost: $("feed-confirm-cost"),
    feedDialogSnack: $("feed-confirm-snack"),
    feedDialogOk: $("feed-confirm-ok"),
    feedDialogCancel: $("feed-confirm-cancel"),
  };

  function stateLabel(name) {
    return ({
      visiting: "Visiting YOU!",
      digesting: "Digesting…",
      sleeping: "Asleep (no peers)",
      hopping: "Hopping!",
      unhatched: "Observing",
      hatching: "Hatching…",
    })[name] || "Unhatched";
  }

  function setConnection(status) {
    state.connected = status === "connected";
    elements.connection.className = `pill pill-${status}`;
    elements.connection.textContent = status === "connected"
      ? "Live"
      : status === "connecting" ? "Connecting…" : "Reconnecting…";
    renderStatusSummary();
  }

  function depRow(name, check, options = {}) {
    const row = document.createElement("div");
    row.className = "dep-row";

    const dot = document.createElement("span");
    const busy = Boolean(options.busy);
    dot.className = `dep-dot ${busy ? "spin" : check?.ok ? "ok" : options.warn ? "warn" : "bad"}`;
    row.appendChild(dot);

    const main = document.createElement("div");
    main.className = "dep-main";
    const label = document.createElement("span");
    label.className = "dep-name";
    label.textContent = name;
    const detail = document.createElement("span");
    detail.className = "dep-detail";
    const detailText = (options.busy && options.busyLabel)
      || (check?.ok ? (check.version || "ready") : check?.error || "not found");
    detail.textContent = detailText + (options.optional && !check?.ok ? " (optional)" : "");
    main.append(label, detail);
    row.appendChild(main);

    if (options.action) {
      const button = document.createElement("button");
      button.className = "button small dep-action";
      button.textContent = options.busy ? options.busyLabel : options.actionLabel;
      button.disabled = Boolean(options.disabled || state.setupBusy);
      button.addEventListener("click", options.action);
      row.appendChild(button);
    } else if (options.link) {
      const link = document.createElement("a");
      link.className = "button small dep-action";
      link.href = options.link;
      link.target = "_blank";
      link.rel = "noreferrer";
      link.textContent = "guide";
      row.appendChild(link);
    }
    return row;
  }

  function renderStatusSummary() {
    if (!elements.statusSummary || !elements.statusDrawer) return;
    if (state.setupMode || !state.deps) {
      elements.statusSummary.hidden = true;
      return;
    }
    const deps = state.deps;
    const parts = [];
    parts.push(deps.x0xd?.ok ? `x0x ${deps.x0xd.version || ""}`.trim() : "x0xd not ready");
    parts.push(deps.ant?.ok ? (deps.ant.version || "ant ready") : "ant missing");
    parts.push(deps.wallet?.ok ? "wallet ready" : "wallet not configured");
    elements.statusSummary.textContent = parts.join(" · ");
    elements.statusSummary.hidden = false;
    const degraded = !deps.x0xd?.ok || !deps.ant?.ok || !deps.wallet?.ok;
    elements.connection.classList.toggle("pill-degraded", degraded);
  }

  function renderStatusDrawer() {
    if (!elements.drawerDeps) return;
    elements.drawerDeps.replaceChildren();
    if (!state.deps) return;
    const deps = state.deps;
    elements.drawerDeps.append(
      depRow("x0x network", deps.x0x_cli),
      depRow("x0x daemon", deps.x0xd, { warn: true }),
      depRow("Autonomi storage", deps.ant, { warn: true, optional: true }),
      depRow("Wallet", { ...deps.wallet, version: deps.wallet?.ok ? "configured" : null }, {
        warn: true,
        optional: true,
        link: "https://docs.autonomi.com/developers/guides/prepare-a-wallet-for-uploads",
      }),
    );
  }

  function renderSetup() {
    if (!elements.setupOverlay) return;
    const deps = state.deps;
    if (!state.setupMode) {
      elements.setupOverlay.hidden = true;
      return;
    }
    elements.setupOverlay.hidden = false;
    elements.setupTitle.textContent = deps?.x0xd?.ok
      ? "Ready when you are"
      : "x0phi needs a few things";
    elements.setupDeps.replaceChildren();
    elements.setupError.hidden = !state.setupError;
    elements.setupError.textContent = state.setupError || "";
    if (!deps) {
      elements.setupDeps.textContent = "Checking dependencies…";
      elements.setupContinue.disabled = true;
      return;
    }

    const busy = state.setupBusy;
    elements.setupDeps.append(
      depRow("x0x network", deps.x0x_cli, {
        actionLabel: deps.x0x_cli?.ok ? "Reinstall" : "Install",
        action: installX0x,
        disabled: !deps.can_install,
        busy: busy === "x0x",
        busyLabel: "installing…",
      }),
      depRow("x0x daemon", deps.x0xd, {
        actionLabel: "Start",
        action: startX0xd,
        disabled: !deps.x0x_cli?.ok,
        busy: busy === "start",
        busyLabel: "starting…",
        warn: !deps.x0xd?.ok && !deps.x0xd?.installed,
      }),
      depRow("Autonomi storage", deps.ant, {
        actionLabel: deps.ant?.ok ? "Reinstall" : "Install",
        action: installAnt,
        disabled: !deps.can_install,
        busy: busy === "ant",
        busyLabel: "installing…",
        optional: true,
        warn: true,
      }),
      depRow("Wallet", { ...deps.wallet, version: deps.wallet?.ok ? "configured" : null }, {
        optional: true,
        warn: true,
        link: "https://docs.autonomi.com/developers/guides/prepare-a-wallet-for-uploads",
      }),
    );
    elements.setupContinue.disabled = !deps.x0xd?.ok || Boolean(busy);
    elements.setupContinue.textContent = busy === "live" ? "Starting…" : "Continue";
  }

  function renderDeps(deps) {
    state.deps = deps;
    renderSetup();
    renderStatusDrawer();
    renderStatusSummary();
  }

  async function fetchDeps() {
    const response = await fetch("/api/deps", { cache: "no-store" });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return response.json();
  }

  async function runDepAction(kind, path) {
    if (state.setupBusy) return;
    state.setupBusy = kind;
    state.setupError = "";
    renderDeps(state.deps || {});
    try {
      const response = await fetch(path, { method: "POST" });
      const result = await response.json();
      if (!response.ok || !result.ok) {
        throw new Error(result.error || `HTTP ${response.status}`);
      }
      renderDeps(await fetchDeps());
    } catch (error) {
      state.setupError = error.message;
    } finally {
      state.setupBusy = null;
      renderDeps(state.deps || {});
    }
  }

  function installX0x() {
    return runDepAction("x0x", "/api/deps/install-x0x");
  }

  function installAnt() {
    return runDepAction("ant", "/api/deps/install-ant");
  }

  function startX0xd() {
    return runDepAction("start", "/api/deps/start-x0xd");
  }

  async function goLive() {
    if (state.setupBusy) return;
    state.setupBusy = "live";
    state.setupError = "";
    renderDeps(state.deps || {});
    try {
      const response = await fetch("/api/deps/go-live", { method: "POST" });
      const result = await response.json();
      if (!response.ok || !result.ok) {
        throw new Error(result.error || `HTTP ${response.status}`);
      }
      renderDeps(await fetchDeps());
      state.setupMode = false;
      elements.setupOverlay.hidden = true;
      renderStatusSummary();
      connect();
      fetchCost();
    } catch (error) {
      state.setupError = error.message;
    } finally {
      state.setupBusy = null;
      renderDeps(state.deps || {});
    }
  }

  function xophiFrame(snapshot, frame) {
    const attention = snapshot?.attention_pct || 0;
    const name = snapshot?.state || "unhatched";
    if (name === "visiting") {
      if (attention > 50) {
        return {
          className: "visiting",
          face: "( x 0 x )",
          body: "/| _ _ |\\",
          feet: frame % 20 >= 10 ? "\\|   |/" : " |/   \\|",
        };
      }
      if (attention > 25) {
        return {
          className: "visiting-bored",
          face: Math.floor(frame / 20) % 2 ? "( x _ x )" : "( x 0 x )",
          body: "/| _ _ |\\",
          feet: " |/   \\|",
        };
      }
      return {
        className: "visiting-bored",
        face: Math.floor(frame / 30) % 2 ? "( -   - )" : "( - _ - )",
        body: "/| _ _ |\\",
        feet: " |/   \\|",
      };
    }
    if (name === "digesting") {
      const frames = [
        ["( x _ x )", "/| ~~~ |\\"],
        ["( x o x )", "/| === |\\"],
        ["( x _ x )", "/| *** |\\"],
        ["( x ~ x )", "/| === |\\"],
      ];
      const [face, body] = frames[Math.floor(frame / 6) % frames.length];
      return { className: "digesting", face, body, feet: " |/   \\|" };
    }
    if (name === "sleeping") {
      const z = ["z", "zZ", "zZz"][Math.floor(frame / 40) % 3];
      return { className: "sleeping", face: `( - _ - ) ${z}`, body: "/| _ _ |\\", feet: " |/   \\|" };
    }
    if (name === "hopping") {
      return { className: "hopping", face: "( > 0 < )", body: "/| _ _ |\\", feet: " |/   \\|" };
    }
    return {
      className: "unhatched",
      face: Math.floor(frame / 20) % 2 ? "( ? . ? )" : "( ? _ ? )",
      body: "/| _ _ |\\",
      feet: " |/   \\|",
    };
  }

  function renderXophi(snapshot, frame) {
    const art = xophiFrame(snapshot, frame);
    const key = `${art.className}|${art.face}|${art.body}|${art.feet}`;
    if (elements.xophiArt.dataset.key === key) return;
    elements.xophiArt.dataset.key = key;
    elements.xophiArt.className = `xophi-art ${art.className}`;
    const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
    svg.setAttribute("viewBox", "0 0 260 120");
    svg.setAttribute("role", "img");
    svg.setAttribute("aria-label", `x0phi: ${stateLabel(snapshot?.state)}`);
    [
      ["face", 130, 35, art.face],
      ["body", 130, 75, art.body],
      ["feet", 130, 105, art.feet],
    ].forEach(([className, x, y, text]) => {
      const node = document.createElementNS("http://www.w3.org/2000/svg", "text");
      node.setAttribute("x", String(x));
      node.setAttribute("y", String(y));
      node.setAttribute("class", className);
      node.setAttribute("text-anchor", "middle");
      node.textContent = text;
      svg.appendChild(node);
    });
    elements.xophiArt.replaceChildren(svg);
  }

  function renderAttention(pct) {
    const value = Math.max(0, Math.min(100, Number(pct) || 0));
    elements.attentionPct.textContent = `${value}%`;
    elements.attentionBar.style.width = `${value}%`;
    elements.attentionBar.className = `attention-fill ${value > 55 ? "high" : value > 25 ? "medium" : "low"}`;
    elements.attentionTrack.setAttribute("aria-valuenow", String(value));
  }

  function logSignature(entries) {
    return entries.map((entry) => `${entry.category}\u0000${entry.text}`).join("\u0001");
  }

  function renderLog(entries) {
    const signature = logSignature(entries);
    if (signature === state.logSignature) return;
    state.logSignature = signature;
    const log = elements.log;
    const wasAtBottom = log.scrollHeight - log.scrollTop - log.clientHeight < 50;
    const prevTop = log.scrollTop;
    const fragment = document.createDocumentFragment();
    entries.slice(-MAX_LOG_ENTRIES).forEach((entry) => {
      const row = document.createElement("div");
      row.className = `log-entry log-${entry.category || "info"}`;
      row.textContent = entry.text;
      fragment.appendChild(row);
    });
    elements.log.replaceChildren(fragment);
    elements.emptyLog.hidden = entries.length > 0;
    elements.logCount.textContent = `${entries.length} ${entries.length === 1 ? "entry" : "entries"}`;
    if (wasAtBottom) {
      log.scrollTop = log.scrollHeight;
    } else {
      log.scrollTop = prevTop;
    }
  }

  function renderJobbieCount() {
    const data = state.trailData;
    const count = Array.isArray(data?.jobbies) ? data.jobbies.length : 0;
    if (!data || (data.checking && count === 0)) {
      elements.jobbieCount.textContent = "…";
      elements.jobbieCount.title = "Counting jobbies along the trail…";
      return;
    }
    if (data.error && count === 0) {
      elements.jobbieCount.textContent = "—";
      elements.jobbieCount.title = data.error;
      return;
    }
    elements.jobbieCount.textContent = String(count);
    elements.jobbieCount.title = `${count} ${count === 1 ? "jobbie" : "jobbies"} returned by the trail`;
  }

  function renderStatus(snapshot) {
    const label = stateLabel(snapshot.state);
    elements.statusPill.textContent = label;
    elements.stateText.textContent = label;
    renderJobbieCount();
    elements.hostAgent.textContent = snapshot.host_agent || "—";
    elements.hostAgent.title = snapshot.host_agent || "";
    if (snapshot.latest_jobbie_addr) {
      elements.latestAddress.textContent = snapshot.latest_jobbie_addr;
      elements.latestAddress.title = snapshot.latest_jobbie_addr;
    } else {
      elements.latestAddress.textContent = "(none)";
      elements.latestAddress.title = "No jobbie yet";
    }

    if (snapshot.digestion_progress !== null && snapshot.digestion_progress !== undefined) {
      elements.digestion.hidden = false;
      elements.digestionBar.style.width = `${Math.round(snapshot.digestion_progress * 100)}%`;
    } else {
      elements.digestion.hidden = true;
      elements.digestionBar.style.width = "0";
    }

    const hosting = Boolean(snapshot.hosting);
    elements.lureSection.hidden = hosting;
    elements.chatInput.disabled = !hosting;
    elements.chatInput.placeholder = hosting
      ? "Say something to x0phi…"
      : "x0phi is away — cast a lure to tempt her back";
    elements.chatHint.textContent = hosting
      ? "Chat reaches x0phi while she is visiting this peer."
      : "x0phi is visiting another peer; the lure panel is available below.";
    updateFeedAvailability(snapshot);
  }

  function xophiTrailData(snapshot) {
    if (!snapshot?.xophi_coords) return null;
    return {
      agent_id: snapshot.host_agent || "",
      coords: snapshot.xophi_coords,
      hex_coords: snapshot.xophi_hex_coords || null,
    };
  }

  function updateFeedAvailability(snapshot) {
    const visiting = snapshot.state === "visiting";
    const canFeed = visiting && Boolean(snapshot.has_store) && Boolean(snapshot.has_wallet) && !state.feedPending;
    elements.feedButtons.forEach((button) => { button.disabled = !canFeed; });
    elements.customFeedButton.disabled = !canFeed;
    elements.customSnack.disabled = !canFeed;

    elements.feedGuidance.className = "hint";
    if (!visiting) {
      elements.feedState.textContent = "x0phi away";
      elements.feedGuidance.textContent = "x0phi must be visiting this peer to receive a snack.";
    } else if (!snapshot.has_store) {
      elements.feedState.textContent = "storage unavailable";
      elements.feedGuidance.textContent = "Install the ant CLI and configure Autonomi to feed x0phi.";
      elements.feedGuidance.classList.add("warn");
    } else if (!snapshot.has_wallet) {
      elements.feedState.textContent = "wallet needed";
      elements.feedGuidance.textContent = "To feed x0phi, set SECRET_KEY in your environment to configure a wallet.";
      elements.feedGuidance.classList.add("warn");
    } else {
      elements.feedState.textContent = state.feedPending ? "feeding…" : "ready";
      elements.feedGuidance.textContent = "Each snack is digested into a permanent jobbie on Autonomi.";
    }
  }

  function renderSnapshot(snapshot) {
    state.snapshot = snapshot;
    renderAttention(snapshot.attention_pct);
    renderLog(Array.isArray(snapshot.log) ? snapshot.log : []);
    renderStatus(snapshot);
    const latest = snapshot.latest_jobbie_addr || null;
    if (latest !== state.trailAddress) {
      state.trailAddress = latest;
      state.trailLoaded = false;
      if (latest) {
        loadTrail(false);
      } else {
        const checking = Boolean(snapshot.nmtb_connecting);
        const emptyData = { jobbies: [], xophi: xophiTrailData(snapshot), error: null, checking };
        state.trailData = emptyData;
        renderJobbieCount();
        if (state.trailMap) state.trailMap.setData(emptyData);
      }
    }
    const nmtbReady = Boolean(snapshot.nmtb_ready);
    const nmtbConnecting = Boolean(snapshot.nmtb_connecting);
    if (nmtbReady !== state.nmtbReady || nmtbConnecting !== state.nmtbConnecting) {
      const wasConnecting = state.nmtbConnecting;
      state.nmtbReady = nmtbReady;
      state.nmtbConnecting = nmtbConnecting;
      // When NMTB finishes scanning (connecting→done) the full multi-head trail
      // is now available; force a reload even if a single address was already shown.
      if (wasConnecting && !nmtbConnecting) state.trailLoaded = false;
      if (!state.trailAddress) state.trailLoaded = false;
      loadTrail(false);
    }
    if (nmtbConnecting && !state.trailPollTimer) {
      state.trailPollTimer = setInterval(() => {
        loadTrail(false);
      }, 1500);
    } else if (!nmtbConnecting && state.trailPollTimer) {
      clearInterval(state.trailPollTimer);
      state.trailPollTimer = null;
    }
    if (state.trailMap) {
      var newXophi = xophiTrailData(snapshot);
      var curId = state.trailMap.data.xophi?.agent_id || null;
      var newId = newXophi?.agent_id || null;
      if (newId !== curId) {
        state.trailMap.data.xophi = newXophi;
        state.trailMap.render(state.trailMap.addresses);
      }
    }
  }

  function sendCommand(command) {
    if (!state.socket || state.socket.readyState !== WebSocket.OPEN) return false;
    state.socket.send(JSON.stringify(command));
    return true;
  }

  function handleMessage(event) {
    let message;
    try {
      message = JSON.parse(event.data);
    } catch (_) {
      return;
    }
    if (message.type === "phase") {
      if (message.phase === "live") {
        state.setupMode = false;
        renderDeps(state.deps || {});
        connect();
      } else {
        state.setupMode = true;
        renderSetup();
      }
    } else if (message.type === "snapshot" && message.snapshot) {
      renderSnapshot(message.snapshot);
    } else if (message.type === "error") {
      appendLocalError(message.message || "command failed");
      if (state.feedPending) {
        state.feedPending = false;
        if (state.snapshot) updateFeedAvailability(state.snapshot);
      }
    } else if (message.type === "command_result" && message.result) {
      handleCommandResult(message.result);
    }
  }

  function handleCommandResult(result) {
    if (result.type === "feed") {
      state.feedPending = false;
      if (state.snapshot) updateFeedAvailability(state.snapshot);
      fetchCost();
    }
  }

  function appendLocalError(text) {
    const row = document.createElement("div");
    row.className = "log-entry log-warn";
    row.textContent = `! ${text}`;
    elements.log.appendChild(row);
    elements.emptyLog.hidden = true;
    elements.log.scrollTop = elements.log.scrollHeight;
  }

  function connect() {
    if (state.setupMode) return;
    clearTimeout(state.reconnectTimer);
    setConnection("connecting");
    const protocol = window.location.protocol === "https:" ? "wss" : "ws";
    const socket = new WebSocket(`${protocol}://${window.location.host}/ws`);
    state.socket = socket;

    socket.addEventListener("open", () => {
      state.reconnectDelay = 250;
      setConnection("connected");
    });
    socket.addEventListener("message", handleMessage);
    socket.addEventListener("close", () => {
      if (state.socket !== socket) return;
      state.connected = false;
      setConnection("offline");
      const delay = state.reconnectDelay;
      state.reconnectDelay = Math.min(5000, Math.round(state.reconnectDelay * 1.8));
      state.reconnectTimer = setTimeout(connect, delay);
    });
    socket.addEventListener("error", () => {
      // close handler owns reconnect; avoid duplicate sockets.
    });
  }

  async function fetchCost() {
    try {
      const response = await fetch("/api/cost", { cache: "no-store" });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      state.cost = await response.json();
      renderCost();
    } catch (error) {
      elements.costText.textContent = `Cost estimate unavailable: ${error.message}`;
      elements.costText.className = "cost-error";
    }
  }

  function formatAttoAnt(raw) {
    if (!raw) return "?";
    // atto-ANT: 1 ANT = 10^18 atto-ANT
    const val = Number(BigInt(raw) * 10000n / (10n ** 18n)) / 10000;
    return val < 0.0001 ? "<0.0001" : val.toFixed(4);
  }

  function formatWei(raw) {
    if (!raw) return "?";
    // wei: 1 ETH = 10^18 wei; show in ETH
    const val = Number(BigInt(raw) * 10000n / (10n ** 18n)) / 10000;
    return val < 0.0001 ? "<0.0001" : val.toFixed(4);
  }

  function renderCost() {
    const cost = state.cost;
    if (!cost || cost.available === false) {
      elements.costText.textContent = cost?.reason || "Cost estimate unavailable.";
      elements.costText.className = "cost-error";
      return;
    }
    const rawAnt = cost.estimated_ant || cost.total_cost || cost.storage_cost || null;
    const rawGas = cost.estimated_gas || cost.gas_cost || null;
    const ant = formatAttoAnt(rawAnt);
    const gas = formatWei(rawGas);
    elements.costText.textContent = `Est. cost: ${ant} ANT + ${gas} ETH gas`;
    elements.costText.title = cost.note || "";
    elements.costText.className = "cost-ready";
  }

  async function loadTrail(manual) {
    if (state.trailLoading) {
      // A fetch is in progress; mark that another is needed once it finishes.
      state.trailPending = true;
      return;
    }
    state.trailLoading = true;
    state.trailPending = false;
    if (elements.trailRefresh) elements.trailRefresh.disabled = true;
    try {
      // Let the server resolve saved/NMTB auto-addresses so a stale address
      // renders as "no jobbies yet" rather than a fetch error.
      const response = await fetch(`/api/trail`, { cache: "no-store" });
      if (!response.ok) throw new Error(`HTTP ${response.status}`);
      const data = await response.json();
      if (state.snapshot?.xophi_coords) {
        data.xophi = Object.assign({}, xophiTrailData(state.snapshot), data.xophi);
      }
      state.trailLoaded = true;
      state.trailData = data;
      renderJobbieCount();
      if (state.trailMap) state.trailMap.setData(data);
    } catch (error) {
      const errorData = {
        jobbies: [],
        xophi: xophiTrailData(state.snapshot),
        error: `Trail unavailable: ${error.message}`,
        checking: false,
      };
      state.trailData = errorData;
      renderJobbieCount();
      if (state.trailMap) state.trailMap.setData(errorData);
    } finally {
      state.trailLoading = false;
      if (elements.trailRefresh) elements.trailRefresh.disabled = false;
      // If a reload was requested while we were in-flight, run it now.
      if (state.trailPending) loadTrail(false);
    }
  }

  function selectTab(name) {
    const trail = name === "trail";
    elements.activityTab.classList.toggle("active", !trail);
    elements.trailTab.classList.toggle("active", trail);
    elements.activityTab.setAttribute("aria-selected", String(!trail));
    elements.trailTab.setAttribute("aria-selected", String(trail));
    elements.activityView.hidden = trail;
    elements.trailView.hidden = !trail;
    if (trail) {
      if (!state.trailMap) {
        state.trailMap = new window.TrailMap({
          svg: $("trail-map"),
          stage: $("trail-stage"),
          tooltip: $("trail-tooltip"),
          coords: $("trail-coords"),
          empty: $("trail-empty"),
          error: $("trail-error"),
        });
        if (state.trailData) {
          state.trailMap.setData(state.trailData);
        } else {
          const xophi = xophiTrailData(state.snapshot);
          if (xophi) {
            state.trailMap.setData({ jobbies: [], xophi, error: null, checking: true });
          }
        }
      }
      state.trailMap.reset();
      if (!state.trailLoaded) {
        loadTrail(false);
      } else if (state.trailData && state.trailMap) {
        // Data was prefetched while on another tab; apply it.
        state.trailMap.setData(state.trailData);
      }
    } else {
      elements.log.scrollTop = elements.log.scrollHeight;
    }
  }

  function submitFeed(snack) {
    const value = String(snack || "").trim();
    if (!value || state.feedPending) return;
    // Populate and show the confirmation dialog
    const cost = state.cost;
    if (cost?.available) {
      const rawAnt = cost.estimated_ant || cost.total_cost || cost.storage_cost || null;
      const rawGas = cost.estimated_gas || cost.gas_cost || null;
      elements.feedDialogCost.textContent =
        `Cost: ${formatAttoAnt(rawAnt)} ANT + ${formatWei(rawGas)} ETH gas`;
    } else {
      elements.feedDialogCost.textContent = "Cost estimate unavailable";
    }
    elements.feedDialogSnack.textContent = `Snack: ${value}`;
    state.pendingSnack = value;
    elements.feedDialog.showModal();
  }

  function confirmFeed() {
    const value = state.pendingSnack;
    state.pendingSnack = null;
    elements.feedDialog.close();
    if (!value || state.feedPending) return;
    if (!sendCommand({ type: "feed", snack: value })) {
      appendLocalError("not connected — cannot feed right now");
      return;
    }
    state.feedPending = true;
    if (state.snapshot) updateFeedAvailability(state.snapshot);
    elements.customSnack.value = "";
  }

  function bind() {
    elements.chatForm.addEventListener("submit", (event) => {
      event.preventDefault();
      const text = elements.chatInput.value.trim();
      if (!text) return;
      if (!sendCommand({ type: "chat", text })) {
        appendLocalError("not connected — message not sent");
        return;
      }
      elements.chatInput.value = "";
    });

    elements.feedButtons.forEach((button) => {
      button.addEventListener("click", () => submitFeed(button.dataset.snack));
    });
    elements.customFeedForm.addEventListener("submit", (event) => {
      event.preventDefault();
      submitFeed(elements.customSnack.value);
    });
    elements.lureForm.addEventListener("submit", (event) => {
      event.preventDefault();
      const bait = elements.lureInput.value.trim();
      if (!bait) return;
      if (!sendCommand({ type: "lure", bait })) {
        appendLocalError("not connected — lure not cast");
        return;
      }
      elements.lureInput.value = "";
    });

    elements.activityTab.addEventListener("click", () => selectTab("activity"));
    elements.trailTab.addEventListener("click", () => selectTab("trail"));
    elements.trailRefresh.addEventListener("click", () => {
      state.trailLoaded = false;
      loadTrail(true);
    });
    elements.trailReset.addEventListener("click", () => state.trailMap?.reset());
    elements.feedDialogOk.addEventListener("click", confirmFeed);
    elements.feedDialogCancel.addEventListener("click", () => {
      state.pendingSnack = null;
      elements.feedDialog.close();
    });
    elements.setupContinue.addEventListener("click", goLive);
    elements.connection.addEventListener("click", () => {
      if (state.setupMode || !state.deps) return;
      elements.statusDrawer.hidden = !elements.statusDrawer.hidden;
    });
    document.addEventListener("click", (event) => {
      if (
        !elements.statusDrawer.hidden
        && !elements.statusDrawer.contains(event.target)
        && !elements.connection.contains(event.target)
      ) {
        elements.statusDrawer.hidden = true;
      }
    });

    document.addEventListener("visibilitychange", () => {
      if (!document.hidden && !state.connected && !state.setupMode) connect();
    });
  }

  let animationFrame = 0;
  let lastPaint = 0;
  function animate(now) {
    if (now - lastPaint >= 50) {
      lastPaint = now;
      animationFrame = (animationFrame + 1) % 1000000;
      if (state.snapshot) renderXophi(state.snapshot, animationFrame);
    }
    requestAnimationFrame(animate);
  }

  bind();
  renderXophi({ state: "unhatched", attention_pct: 0 }, 0);
  selectTab("activity");

  (async function boot() {
    try {
      const deps = await fetchDeps();
      state.deps = deps;
      state.setupMode = !deps.x0xd?.ok;
      renderDeps(deps);
      if (deps.x0xd?.ok) {
        await fetch("/api/deps/go-live", { method: "POST" });
        const live = await fetchDeps();
        state.setupMode = !live.x0xd?.ok || !live.live;
        renderDeps(live);
        if (!state.setupMode) {
          connect();
          fetchCost();
        }
      }
    } catch (error) {
      state.setupMode = true;
      state.setupError = `Cannot reach x0phi setup: ${error.message}`;
      renderSetup();
    }
  })();

  requestAnimationFrame(animate);
})();