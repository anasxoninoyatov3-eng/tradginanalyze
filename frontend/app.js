"use strict";

const $ = (id) => document.getElementById(id);
const HOSTS = ["wss://data-stream.binance.vision", "wss://stream.binance.com:9443"];
const EMAS = [[20, "#4aa3ff"], [50, "#c77dff"], [200, "#FCD535"]];
const BIAS = { Bullish: ["O'sish", "text-up"], Bearish: ["Tushish", "text-down"], Neutral: ["Neytral", "text-gold"] };
const STATUS = { pending: "kutmoqda", open: "ochiq", closed: "yopilgan", cancelled: "bekor" };

const state = { symbol: "BTC/USDT", timeframe: "15m", key: "", config: null, settings: null, report: null };
let chart, candleSeries, volumeSeries, emaSeries = [];
let candles = [];
let emaPrev = [];        // EMA values at the last closed candle
let priceLines = [];
let linePrices = [];
let market = null;       // live Binance socket
let generation = 0;      // drops messages from sockets of an earlier pair or timeframe
let hostIndex = 0;
let dirty = false;
let pollTimer = 0;       // Gate.io coins are polled, they have no Binance stream
let busy = false;        // an AI request is running

// --- helpers -----------------------------------------------------------------

function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text; // model text is never parsed as HTML
  if (className) node.className = className;
  return node;
}

function button(text, onClick, className = "btn") {
  const node = el("button", text, className);
  node.type = "button";
  node.onclick = onClick;
  return node;
}

function fmt(value) {
  if (value === null || value === undefined) return "—";
  const digits = Math.abs(value) >= 1 ? { maximumFractionDigits: 2 } : { maximumSignificantDigits: 5 };
  return value.toLocaleString("en-US", digits);
}

function setStatus(text, isError = false) {
  $("status").textContent = text;
  $("status").className = `min-h-5 ${isError ? "text-down" : "text-muted"}`;
}

function toast(text, action) {
  const box = $("toast");
  box.replaceChildren(el("p", text));
  if (action) box.append(button("Ko'rish", () => { box.hidden = true; action(); }, "btn mt-1"));
  box.hidden = false;
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => { box.hidden = true; }, 12000);
}

async function api(path, body) {
  let response;
  try {
    response = await fetch(path, {
      method: body === undefined ? "GET" : "POST",
      headers: { "X-App-Key": state.key, "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  } catch {
    throw new Error("Serverga ulanib bo'lmadi. Kompyuterda terminal ishlayaptimi?");
  }
  if (response.status === 401) showLogin();
  if (!response.ok) {
    const error = await response.json().catch(() => ({}));
    throw new Error(typeof error.detail === "string" ? error.detail : `Xato ${response.status}`);
  }
  return response.headers.get("content-type")?.startsWith("audio/") ? response.arrayBuffer() : response.json();
}

// --- chart -------------------------------------------------------------------

function createChart() {
  chart = LightweightCharts.createChart($("chart"), {
    autoSize: true,
    layout: { background: { color: "#161A1E" }, textColor: "#848E9C" },
    grid: { vertLines: { color: "#20252b" }, horzLines: { color: "#20252b" } },
    rightPriceScale: { borderColor: "#2B3139" },
    timeScale: { borderColor: "#2B3139", timeVisible: true },
    handleScroll: { vertTouchDrag: false }, // let the page scroll on phones
  });
  candleSeries = chart.addCandlestickSeries({
    upColor: "#0ECB81", downColor: "#F6465D", borderVisible: false, wickUpColor: "#0ECB81", wickDownColor: "#F6465D",
    // Keep AI levels inside the visible price range.
    autoscaleInfoProvider: (original) => {
      const info = original();
      if (info && linePrices.length) {
        info.priceRange.minValue = Math.min(info.priceRange.minValue, ...linePrices);
        info.priceRange.maxValue = Math.max(info.priceRange.maxValue, ...linePrices);
      }
      return info;
    },
  });
  volumeSeries = chart.addHistogramSeries({ priceScaleId: "vol", priceFormat: { type: "volume" }, lastValueVisible: false, priceLineVisible: false });
  chart.priceScale("vol").applyOptions({ scaleMargins: { top: 0.82, bottom: 0 } });
  emaSeries = EMAS.map(([, color]) => chart.addLineSeries({ color, lineWidth: 1, lastValueVisible: false, priceLineVisible: false, crosshairMarkerVisible: false }));
}

const toCandle = (t, o, h, l, c, v) => ({
  time: t / 1000 - new Date(t).getTimezoneOffset() * 60, // chart shows local time
  openTime: t, open: +o, high: +h, low: +l, close: +c, volume: +v,
});
const volumeBar = (c) => ({ time: c.time, value: c.volume, color: c.close >= c.open ? "#0ECB8155" : "#F6465D55" });
const alpha = (period) => 2 / (period + 1);

function emaValues(period) {
  const out = [];
  let value = null;
  let sum = 0;
  candles.forEach((c, i) => {
    if (i < period) sum += c.close;
    if (i === period - 1) value = sum / period;
    else if (i >= period) value += alpha(period) * (c.close - value);
    out.push(value);
  });
  return out;
}

function drawHistory() {
  const last = candles[candles.length - 1];
  const precision = last.close >= 100 ? 2 : last.close >= 1 ? 4 : last.close >= 0.01 ? 5 : 8;
  candleSeries.applyOptions({ priceFormat: { type: "price", precision, minMove: 10 ** -precision } });
  candleSeries.setData(candles);
  volumeSeries.setData(candles.map(volumeBar));
  emaPrev = EMAS.map(([period], i) => {
    const values = emaValues(period);
    emaSeries[i].setData(candles.map((c, j) => ({ time: c.time, value: values[j] })).filter((p) => p.value !== null));
    return values[values.length - 2] ?? null;
  });
  chart.timeScale().setVisibleLogicalRange({ from: candles.length - (window.innerWidth < 640 ? 70 : 140), to: candles.length + 6 });
}

function liveEma(i, close) {
  return emaPrev[i] === null ? null : emaPrev[i] + alpha(EMAS[i][0]) * (close - emaPrev[i]);
}

// Redraw at most once per frame, however fast trades arrive.
function paint() {
  if (dirty) return;
  dirty = true;
  requestAnimationFrame(() => {
    dirty = false;
    const c = candles[candles.length - 1];
    if (!c) return;
    candleSeries.update(c);
    volumeSeries.update(volumeBar(c));
    EMAS.forEach((_, i) => {
      const value = liveEma(i, c.close);
      if (value !== null) emaSeries[i].update({ time: c.time, value });
    });
    showPrice(c.close);
  });
}

function showPrice(value) {
  $("price").textContent = fmt(value);
  document.title = `${fmt(value)} ${state.symbol} · AI Terminal`;
}

function onKline(k) {
  const candle = toCandle(k.t, k.o, k.h, k.l, k.c, k.v);
  const last = candles[candles.length - 1];
  if (!last || candle.openTime < last.openTime) return;
  if (candle.openTime > last.openTime) {
    emaPrev = emaPrev.map((_, i) => liveEma(i, last.close));
    candles.push(candle);
  } else {
    candles[candles.length - 1] = candle;
  }
  paint();
}

function onTrade(trade) {
  const last = candles[candles.length - 1];
  const next = candles.length > 1 ? last.openTime + (last.openTime - candles[candles.length - 2].openTime) : Infinity;
  if (!last || trade.T < last.openTime || trade.T >= next) return;
  const price = +trade.p;
  last.close = price;
  last.high = Math.max(last.high, price);
  last.low = Math.min(last.low, price);
  paint();
}

function onDepth(book) {
  const total = (side) => side.reduce((sum, [, quantity]) => sum + +quantity, 0);
  const bids = total(book.bids);
  const share = (bids / (bids + total(book.asks))) * 100 || 50;
  $("bid-bar").style.width = `${share}%`;
  $("bid-pct").textContent = `Xarid ${share.toFixed(0)}%`;
  $("ask-pct").textContent = `Sotuv ${(100 - share).toFixed(0)}%`;
}

function onTicker(t) {
  const change = ((+t.c - +t.o) / +t.o) * 100;
  $("change").textContent = `${change > 0 ? "+" : ""}${change.toFixed(2)}% (24 soat)`;
  $("change").className = change >= 0 ? "text-up" : "text-down";
}

function pollMarket(id) {
  $("live").textContent = "● jonli (3s)";
  $("live").className = "text-xs text-up";
  $("bid-pct").textContent = "Xarid —";
  $("ask-pct").textContent = "Sotuv —";
  $("bid-bar").style.width = "50%";
  const tick = async () => {
    try {
      const { candles: rows } = await api(`/api/klines?${new URLSearchParams({ symbol: state.symbol, timeframe: state.timeframe, limit: 3 })}`);
      if (id !== generation) return;
      rows.forEach(([t, o, h, l, c, v]) => onKline({ t, o, h, l, c, v }));
      $("live").textContent = "● jonli (3s)";
      $("live").className = "text-xs text-up";
    } catch {
      if (id !== generation) return;
      $("live").textContent = "● uzildi";
      $("live").className = "text-xs text-down";
    }
    pollTimer = setTimeout(tick, 3000);
  };
  tick();
}

function connectMarket(id) {
  const name = state.symbol.replace("/", "").toLowerCase();
  const streams = [`${name}@kline_${state.timeframe}`, `${name}@aggTrade`, `${name}@depth20@100ms`, `${name}@miniTicker`];
  const socket = new WebSocket(`${HOSTS[hostIndex]}/stream?streams=${streams.join("/")}`);
  market = socket;
  socket.onopen = () => { $("live").textContent = "● jonli"; $("live").className = "text-xs text-up"; };
  socket.onmessage = (event) => {
    if (id !== generation) return;
    const { stream, data } = JSON.parse(event.data);
    if (stream.includes("@kline")) onKline(data.k);
    else if (stream.includes("@aggTrade")) onTrade(data);
    else if (stream.includes("@depth")) onDepth(data);
    else onTicker(data);
  };
  socket.onclose = () => {
    if (id !== generation) return;
    $("live").textContent = "● uzildi";
    $("live").className = "text-xs text-down";
    hostIndex = (hostIndex + 1) % HOSTS.length;
    setTimeout(() => { if (id === generation) loadMarket(); }, 3000); // reload to fill the gap
  };
}

async function loadMarket() {
  const id = ++generation;
  market?.close();
  clearTimeout(pollTimer);
  try {
    const data = await api(`/api/klines?${new URLSearchParams({ symbol: state.symbol, timeframe: state.timeframe })}`);
    if (id !== generation) return;
    candles = data.candles.map((row) => toCandle(...row));
    drawHistory();
    showPrice(candles[candles.length - 1].close);
    const external = data.source === "gate";
    $("source").textContent = external ? "Manba: Gate.io futures" : "Manba: Binance spot";
    if (external) pollMarket(id);
    else connectMarket(id);
    api(`/api/funding?symbol=${encodeURIComponent(state.symbol)}`).then(({ funding }) => {
      if (id !== generation) return;
      const rate = funding?.rate_pct;
      $("funding").textContent = rate === null || rate === undefined ? "Funding —" : `Funding ${rate}%`;
    }).catch(() => {});
  } catch (error) {
    if (id === generation) setStatus(error.message, true);
  }
}

// --- report ------------------------------------------------------------------

function clearLines() {
  priceLines.forEach((line) => candleSeries.removePriceLine(line));
  priceLines = [];
  linePrices = [];
}

function drawSetup(side) {
  clearLines();
  const setup = state.report?.report[side === "long" ? "bullish_setup" : "bearish_setup"];
  if (!setup) return;
  const arrow = side === "long" ? "↑" : "↓";
  [
    [setup.entry_low, "#FCD535", `Kirish ${arrow}`], [setup.entry_high, "#FCD535", `Kirish ${arrow}`],
    [setup.stop_loss, "#F6465D", "SL"], [setup.take_profit_1, "#0ECB81", "TP1"], [setup.take_profit_2, "#0ECB81", "TP2"],
  ].forEach(([price, color, title]) => {
    priceLines.push(candleSeries.createPriceLine({ price, color, title, lineWidth: 1, lineStyle: 2, axisLabelVisible: true }));
    linePrices.push(price);
  });
}

function box(title, icon, ...children) {
  const node = el("details", undefined, "card");
  node.open = true;
  const summary = el("summary", ` ${title}`);
  const mark = el("i", undefined, `fa-solid ${icon}`);
  mark.setAttribute("aria-hidden", "true");
  summary.prepend(mark);
  node.append(summary, ...children);
  return node;
}

function list(items) {
  const node = el("ul", undefined, "list-disc pl-5");
  node.append(...items.map((item) => el("li", item)));
  return node;
}

function setupCard(event, side) {
  const s = event.report[side === "long" ? "bullish_setup" : "bearish_setup"];
  const grid = el("div", undefined, "grid grid-cols-2 gap-1 my-2 tabular-nums");
  [
    ["Kirish", `${fmt(s.entry_low)} – ${fmt(s.entry_high)}`], ["Stop-loss", fmt(s.stop_loss)],
    [`TP1 (1:${s.risk_reward_tp1})`, fmt(s.take_profit_1)], [`TP2 (1:${s.risk_reward_tp2})`, fmt(s.take_profit_2)],
  ].forEach(([name, value]) => {
    const cell = el("div", undefined, "stat");
    cell.append(el("div", name, "text-xs text-muted"), el("div", value));
    grid.append(cell);
  });
  const trade = button(side === "long" ? "Long ochish" : "Short ochish", async () => {
    trade.disabled = true;
    try {
      const result = await api("/api/trade", { id: event.id, side, mode: state.settings.mode });
      toast(result.status === "open" ? "Savdo ochildi" : "Order kirish zonasini kutmoqda");
      loadTrades();
    } catch (error) {
      toast(error.message);
    }
    trade.disabled = false;
  }, `btn flex-1 ${side === "long" ? "bg-up text-black" : "bg-down text-white"}`);
  const actions = el("div", undefined, "flex gap-2");
  actions.append(button("Grafikda", () => drawSetup(side)), trade);
  const node = box(side === "long" ? "Long ssenariy" : "Short ssenariy",
    side === "long" ? "fa-arrow-trend-up text-up" : "fa-arrow-trend-down text-down", el("p", s.trigger), grid);
  if (s.risk_reward_tp1 < 1) node.append(el("p", "Diqqat: TP1 foydasi xavfdan kichik.", "text-gold text-xs"));
  node.append(actions);
  return node;
}

function showReport(event) {
  state.report = event;
  const r = event.report;
  const [label, tone] = BIAS[r.bias];
  const meter = el("div", undefined, "meter my-2");
  const fill = el("div");
  fill.style.width = `${r.confidence}%`;
  meter.append(fill);
  const head = box("AI xulosa", "fa-robot text-gold",
    el("p", `${label} · ${r.confidence}%`, `text-2xl font-bold ${tone}`), meter,
    el("p", r.voice_summary_uz));
  if (r.reasons?.length) head.append(el("p", "Sabablar:", "font-semibold mt-2"), list(r.reasons));
  if (event.question) head.append(el("p", `Savol: ${event.question}`, "text-muted text-xs"));
  if (event.signals.length) head.append(el("p", `Signal: ${event.signals.join(", ")}`, "text-gold text-xs"));
  if (event.auto_trade) head.append(el("p", event.auto_trade, "text-gold"));
  head.append(el("p", `${event.symbol} ${event.timeframe} · ${event.market} · ${event.model}`, "text-muted text-xs"));
  const structure = box("Bozor tuzilishi", "fa-layer-group", el("p", r.structure.trend),
    el("p", `Support: ${r.structure.support_levels.map(fmt).join(" · ") || "—"}`, "text-up"),
    el("p", `Resistance: ${r.structure.resistance_levels.map(fmt).join(" · ") || "—"}`, "text-down"),
    list(r.structure.liquidity_zones));
  const risks = box("Xavflar", "fa-triangle-exclamation text-gold", el("p", `Bekor bo'lish darajasi: ${fmt(r.invalidation)}`), list(r.risks),
    el("p", event.disclaimer, "text-gold text-xs mt-1"));
  $("report").replaceChildren(head, setupCard(event, "long"), setupCard(event, "short"), structure, risks);
  $("replay").hidden = false;
  drawSetup(r.bias === "Bearish" ? "short" : "long");
}

function clearReport() {
  state.report = null;
  $("report").replaceChildren();
  $("replay").hidden = true;
  clearLines();
}

async function speak(event) {
  busy = true; // keeps hands-free listening quiet until the clip starts
  try {
    await Voice.play(await api("/api/tts", { id: event.id }));
  } catch (error) {
    $("voice-hint").textContent = `Ovoz xizmati ishlamadi: ${error.message}`;
    Voice.speakWithBrowser(event.report.voice_summary_uz);
  } finally {
    busy = false;
  }
}

function presentAnalysis(event) {
  if (event.symbol !== state.symbol || event.timeframe !== state.timeframe) select(event.symbol, event.timeframe);
  showReport(event);
  setStatus("");
  if ($("voice-on").checked) speak(event);
}

async function runAI(path, body, message) {
  const buttons = [$("analyze"), $("mic"), $("ask").querySelector("button")];
  buttons.forEach((b) => { b.disabled = true; });
  busy = true;
  setStatus(message);
  try {
    presentAnalysis(await api(path, body));
  } catch (error) {
    setStatus(error.message, true);
  } finally {
    busy = false;
    buttons.forEach((b) => { b.disabled = false; });
  }
}

const current = () => ({ symbol: state.symbol, timeframe: state.timeframe });
const ask = (extra) => runAI("/api/ask", { ...current(), ...extra }, "AI savolingizni tahlil qilmoqda…");

// --- trading -----------------------------------------------------------------

function applySettings(settings) {
  state.settings = settings;
  $("mode").value = settings.mode;
  $("risk").value = String(settings.risk_pct);
  $("auto").checked = settings.auto_execute;
  $("watch").checked = settings.watch.enabled;
  $("watch-label").textContent = settings.watch.enabled
    ? `Auto-Watch: ${settings.watch.symbol} ${settings.watch.timeframe}`
    : "Auto-Watch (har sham yopilishida signal izlaydi)";
  $("reset").hidden = settings.mode !== "paper";
  $("deep").checked = settings.deep;
  const pilot = settings.autopilot;
  $("ap-toggle").setAttribute("aria-pressed", String(pilot.enabled));
  $("ap-toggle").textContent = pilot.enabled ? "To'xtatish" : "Yoqish";
  $("ap-minutes").value = String(pilot.minutes);
  $("ap-confidence").value = String(pilot.confidence);
  $("ap-timeframe").value = pilot.timeframe;
}

async function saveSettings(changes) {
  try {
    applySettings(await api("/api/settings", changes));
    loadTrades();
  } catch (error) {
    toast(error.message);
    applySettings(state.settings);
  }
}

async function loadTrades() {
  if (!state.settings) return;
  try {
    const { trades, stats, autopilot } = await api(`/api/trades?mode=${state.settings.mode}`);
    showAutopilot(autopilot);
    const cells = [
      ["Balans", stats.balance === null ? "Testnet" : `$${fmt(stats.balance)}`],
      ["Yopilgan PnL", `$${fmt(stats.pnl)}`], ["Ochiq PnL", `$${fmt(stats.unrealized)}`],
      ["Win rate", stats.win_rate === null ? "—" : `${stats.win_rate}% (${stats.wins}/${stats.closed})`],
    ];
    $("stats").replaceChildren(...cells.map(([name, value]) => {
      const cell = el("div", undefined, "stat");
      cell.append(el("div", name, "text-xs text-muted"), el("div", value, "tabular-nums"));
      return cell;
    }));
    // Rebuild only on change, so a button is not replaced while it is being tapped.
    const signature = JSON.stringify(trades);
    if (signature === $("trades").dataset.signature) return;
    $("trades").dataset.signature = signature;
    $("trades").replaceChildren(...trades.map((t) => {
      const row = el("div", undefined, "stat flex justify-between items-center gap-2");
      const info = el("div", undefined, "min-w-0");
      const result = t.status === "closed" ? ` · ${t.pnl >= 0 ? "+" : ""}${fmt(t.pnl)}$` : "";
      info.append(
        el("div", `${t.symbol} ${t.side.toUpperCase()} · ${STATUS[t.status]}${result}`,
          t.status === "closed" ? (t.pnl >= 0 ? "text-up" : "text-down") : ""),
        el("div", `Kirish ${fmt(t.entry ?? t.entry_low)} · SL ${fmt(t.stop)} · TP2 ${fmt(t.tp2)}${t.reason ? ` · ${t.reason}` : ""}`,
          "text-xs text-muted break-words"),
      );
      row.append(info);
      if (t.status === "open" || t.status === "pending") {
        row.append(button("Yopish", async () => {
          try { await api(`/api/trade/${t.id}/close`, {}); } catch (error) { toast(error.message); }
          loadTrades();
        }, "btn"));
      }
      return row;
    }));
  } catch (error) {
    setStatus(error.message, true);
  }
}

function showAutopilot({ log, next_in: next }) {
  const enabled = state.settings.autopilot.enabled;
  $("ap-status").textContent = !enabled ? "O'chirilgan"
    : next ? `Ishlayapti · keyingi tekshiruv ${Math.floor(next / 60)}:${String(next % 60).padStart(2, "0")} dan keyin` : "Bozorni tekshirmoqda…";
  $("ap-status").className = `text-xs ${enabled ? "text-up" : "text-muted"}`;
  $("ap-log").replaceChildren(...log.slice(0, 4).map((d) =>
    el("li", `${new Date(d.time * 1000).toLocaleTimeString([], { hour: "2-digit", minute: "2-digit" })} · ${d.text}`)));
}

// --- market overview ---------------------------------------------------------

function coin({ symbol, price, change }) {
  const node = button("", () => select(symbol, state.timeframe), "coin");
  node.dataset.symbol = symbol;
  node.setAttribute("aria-pressed", String(symbol === state.symbol));
  const tone = change >= 0 ? "text-up" : "text-down";
  node.append(el("div", symbol.replace("/USDT", ""), "font-semibold"),
    el("div", `${fmt(price)} `, "text-xs tabular-nums"));
  node.lastChild.append(el("span", `${change > 0 ? "+" : ""}${(change ?? 0).toFixed(2)}%`, tone));
  return node;
}

async function loadOverview() {
  try {
    const { watchlist, movers } = await api("/api/market");
    $("symbols").replaceChildren(...watchlist.map(coin));
    $("movers").replaceChildren(...movers.map(coin));
    const shown = [...watchlist, ...movers].find((c) => c.symbol === state.symbol);
    if (shown && $("source").textContent.includes("Gate")) onTicker({ c: shown.price, o: shown.price / (1 + shown.change / 100) });
  } catch (error) {
    setStatus(error.message, true);
  }
}

// --- server events -----------------------------------------------------------

function connectEvents() {
  const socket = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  socket.onopen = () => socket.send(JSON.stringify({ key: state.key }));
  socket.onmessage = ({ data }) => {
    const message = JSON.parse(data);
    if (message.type === "trades") loadTrades();
    else if (message.type === "settings") applySettings(message.settings);
    else if (message.type === "status") toast(message.text);
    else if (message.type === "analysis") {
      if ($("voice-on").checked) speak(message);
      const show = () => { if (message.symbol !== state.symbol || message.timeframe !== state.timeframe) select(message.symbol, message.timeframe); showReport(message); };
      if (message.symbol === state.symbol && message.timeframe === state.timeframe) show();
      else toast(`Signal: ${message.symbol} ${message.timeframe}`, show);
      if (message.auto_trade) toast(message.auto_trade);
    }
  };
  socket.onclose = (event) => { if (event.code !== 4401) setTimeout(connectEvents, 3000); };
}

// --- controls ----------------------------------------------------------------

function markPills() {
  for (const node of [...$("symbols").children, ...$("movers").children]) node.setAttribute("aria-pressed", String(node.dataset.symbol === state.symbol));
  for (const node of $("timeframes").children) node.setAttribute("aria-pressed", String(node.textContent === state.timeframe));
  $("pair").textContent = state.symbol;
}

function select(symbol, timeframe) {
  state.symbol = symbol;
  state.timeframe = timeframe;
  markPills();
  clearReport();
  $("change").textContent = "";
  $("funding").textContent = "Funding —";
  loadMarket();
}

function micError(error) {
  setStatus(error?.name === "NotAllowedError" ? "Mikrofonga ruxsat berilmadi" : `Mikrofon xatosi: ${error.message}`, true);
}

async function startTalking() {
  $("copilot").open = true;
  if (!Voice.supported()) {
    const secure = `https://${location.hostname}:${state.config.https_port}`;
    setStatus(`Mikrofon faqat HTTPS yoki localhost'da ishlaydi. Oching: ${secure}`, true);
    $("voice-hint").textContent = `Telefonda ${secure} manzilini oching va ogohlantirishda davom etishni tanlang.`;
    return;
  }
  try {
    await Voice.start((audio) => ask({ audio }), micError);
    $("voice-hint").textContent = "Gapiring… tugatgach qo'yib yuboring yoki yana bosing.";
  } catch (error) {
    micError(error);
  }
}

function showHands() {
  const on = Voice.hearing();
  $("hands").setAttribute("aria-pressed", String(on));
  $("hands").querySelector("span").textContent = `Eshitish rejimi: ${on ? "yoqiq" : "o'chiq"}`;
  $("voice-hint").textContent = on ? "Gapiravering: to'xtaganingizda savol yuboriladi." : "";
}

async function toggleHands() {
  if (Voice.hearing()) Voice.stopListening();
  else if (!Voice.supported()) return startTalking(); // shows why the microphone is unavailable
  else {
    try {
      await Voice.listen((audio) => ask({ audio }), micError, () => busy);
    } catch (error) {
      micError(error);
    }
  }
  showHands();
}

function bindMic() {
  let pressedAt = 0;
  let starting = null;
  $("mic").onpointerdown = (event) => {
    event.preventDefault();
    if (Voice.recording()) { Voice.stop(); pressedAt = 0; return; }
    pressedAt = Date.now();
    $("mic").setPointerCapture(event.pointerId);
    starting = startTalking();
  };
  const release = async () => {
    if (!pressedAt) return;
    const held = Date.now() - pressedAt > 400; // a short tap keeps recording until the next tap
    pressedAt = 0;
    await starting;
    if (held) Voice.stop();
  };
  $("mic").onpointerup = release;
  $("mic").onpointercancel = release;
  $("mic").onclick = (event) => { if (event.detail === 0) Voice.recording() ? Voice.stop() : startTalking(); }; // keyboard
}

function bindControls() {
  $("analyze").onclick = () => runAI("/api/analyze", current(), "AI tahlil qilmoqda… Bir daqiqagacha davom etishi mumkin.");
  $("replay").onclick = () => state.report && speak(state.report);
  $("copilot-btn").onclick = () => {
    $("copilot").open = true;
    $("copilot").scrollIntoView({ behavior: "smooth", block: "center" });
    $("question").focus({ preventScroll: true });
  };
  $("search").onsubmit = (event) => {
    event.preventDefault();
    let value = $("custom").value.trim().toUpperCase().replace("-", "/");
    if (!value) return;
    if (!value.includes("/")) value = value.endsWith("USDT") ? `${value.slice(0, -4)}/USDT` : `${value}/USDT`;
    $("custom").value = "";
    setStatus("");
    select(value, state.timeframe);
  };
  $("ask").onsubmit = (event) => {
    event.preventDefault();
    const text = $("question").value.trim();
    if (text) { $("question").value = ""; ask({ text }); }
  };
  $("voice-on").onchange = () => { if (!$("voice-on").checked) Voice.stopSpeaking(); };
  $("mode").onchange = () => saveSettings({ mode: $("mode").value });
  $("risk").onchange = () => saveSettings({ risk_pct: +$("risk").value });
  $("auto").onchange = () => saveSettings({ auto_execute: $("auto").checked });
  $("watch").onchange = () => saveSettings({ watch_enabled: $("watch").checked, watch_symbol: state.symbol, watch_timeframe: state.timeframe });
  $("deep").onchange = () => saveSettings({ deep: $("deep").checked });
  $("ap-toggle").onclick = () => saveSettings({ autopilot: !state.settings.autopilot.enabled });
  $("ap-minutes").onchange = () => saveSettings({ autopilot_minutes: +$("ap-minutes").value });
  $("ap-confidence").onchange = () => saveSettings({ autopilot_confidence: +$("ap-confidence").value });
  $("ap-timeframe").onchange = () => saveSettings({ autopilot_timeframe: $("ap-timeframe").value });
  $("hands").onclick = toggleHands;
  $("reset").onclick = async () => {
    if (!confirm("Paper balans va tarix o'chirilsinmi?")) return;
    await api("/api/paper/reset", {}).catch((error) => toast(error.message));
    loadTrades();
  };
  bindMic();
}

function showLogin() {
  $("app").hidden = true;
  $("mic").hidden = true;
  $("login").hidden = false;
}

async function start() {
  state.config = await api("/api/config");
  $("login").hidden = true;
  $("app").hidden = false;
  $("mic").hidden = false;
  $("timeframes").replaceChildren(...state.config.timeframes.filter((t) => t !== "1d").map((t) => button(t, () => select(state.symbol, t), "pill")));
  $("mode").options[1].disabled = !state.config.testnet;
  if (!state.config.testnet) $("mode").options[1].textContent = "Testnet (kalit yo'q)";
  $("voice-hint").textContent = state.config.elevenlabs ? "Ovoz: ElevenLabs" : "Ovoz: Gemini (ElevenLabs kaliti kiritilmagan)";
  applySettings(state.config.settings);
  createChart();
  bindControls();
  select(state.config.symbols[0], state.timeframe);
  loadOverview();
  setInterval(() => { if (!document.hidden) loadOverview(); }, 15000);
  connectEvents();
  loadTrades();
  setInterval(() => { if (!document.hidden) loadTrades(); }, 5000);
}

function storedKey() {
  const fromUrl = new URLSearchParams(location.hash.slice(1)).get("key");
  if (fromUrl) {
    localStorage.setItem("key", fromUrl);
    history.replaceState(null, "", location.pathname);
  }
  return localStorage.getItem("key") || "";
}

$("login").onsubmit = (event) => {
  event.preventDefault();
  state.key = $("password").value.trim();
  localStorage.setItem("key", state.key);
  start().catch((error) => alert(error.message));
};

state.key = storedKey();
if (state.key) start().catch((error) => { showLogin(); alert(error.message); });
else showLogin();
