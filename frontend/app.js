const C = window.LINTAS_CONFIG;
const rp = (n) => "Rp" + Number(n || 0).toLocaleString("id-ID");
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
async function api(path, opts = {}) {
  const res = await fetch(C.API_URL + path, { ...opts, headers: { "Content-Type": "application/json", "x-api-key": C.API_KEY } });
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || data.message || res.statusText);
  return data;
}
function bars(el, items, label, value) {
  const max = Math.max(1, ...items.map(value));
  el.innerHTML = items.map((i) => `<div class="bar" title="${esc(label(i))}: ${value(i)}" style="height:${(value(i) / max) * 100}%"><span>${esc(label(i))}</span></div>`).join("");
}
async function loadRoutes() {
  const d = await api(`/analytics/routes?start_date=${start.value}&end_date=${end.value}`);
  bars(document.getElementById("route-bars"), d.results, (r) => r.route_id, (r) => +r.trips);
  document.getElementById("routes").innerHTML = d.results.map((r) =>
    `<tr><td>${esc(r.route_id)} ${esc(r.route_name)}</td><td>${(+r.trips).toLocaleString("id-ID")}</td><td>${rp(r.revenue)}</td><td>${r.avg_duration_min} menit</td><td>${r.peak_load_pct}%</td></tr>`).join("");
}
async function loadRealtime() {
  const d = await api(`/metrics/realtime?route_id=${document.getElementById("rt-route").value}`);
  document.getElementById("rt-summary").textContent = `${d.total_taps_in} tap masuk, ${rp(d.total_revenue)} pada ${d.date}`;
  bars(document.getElementById("rt-bars"), d.hours.sort((a, b) => a.hour - b.hour), (h) => h.hour, (h) => +h.taps_in);
}
async function loadOd() {
  const d = await api(`/analytics/od?route_id=${document.getElementById("od-route").value}&time_band=${document.getElementById("od-band").value}`);
  document.getElementById("od").innerHTML = d.results.map((r) => `<li>${esc(r.origin_name)} → ${esc(r.destination_name)}: <b>${r.trips}</b> perjalanan</li>`).join("");
}
async function loadSegments() {
  const d = await api("/analytics/segments");
  const groups = {};
  d.results.forEach((s) => (groups[s.segment] = groups[s.segment] || []).push(s));
  document.getElementById("segments").innerHTML = Object.entries(groups).map(([seg, list]) =>
    `<div class="seg"><b>${esc(seg)}</b> ${list.length} halte · ${list.slice(0, 3).map((s) => esc(s.stop_name)).join(", ")}</div>`).join("");
}
let currentExec;
async function runPipeline() {
  const d = await api("/pipeline/execute", { method: "POST", body: JSON.stringify({ key: document.getElementById("key").value, emr_cluster_id: C.EMR_CLUSTER_ID }) });
  currentExec = d.executionArn; pollStatus();
}
async function pollStatus() {
  if (!currentExec) return;
  const d = await api(`/pipeline/status?executionArn=${encodeURIComponent(currentExec)}`);
  document.getElementById("exec").textContent = `${d.status} · ${currentExec.split(":").pop()}`;
  document.getElementById("states").innerHTML = Object.entries(d.states).map(([n, s]) => `<li>${esc(n)}: ${s}</li>`).join("");
  if (d.status === "RUNNING") setTimeout(pollStatus, 5000); else loadExecutions();
}
async function loadExecutions() {
  const d = await api("/pipeline/executions?limit=5");
  document.getElementById("executions").innerHTML = d.executions.map((e) => `<li>${e.status} · ${esc(String(e.startDate))}</li>`).join("");
}
document.getElementById("load-routes").onclick = () => loadRoutes().catch(alert);
document.getElementById("load-rt").onclick = () => loadRealtime().catch(alert);
document.getElementById("load-od").onclick = () => loadOd().catch(alert);
document.getElementById("run").onclick = () => runPipeline().catch(alert);
(async () => {
  try { const h = await api("/health"); document.getElementById("health").textContent = "API " + h.status; } catch (_) { document.getElementById("health").textContent = "API tidak terhubung"; }
  [loadRoutes, loadRealtime, loadOd, loadSegments, loadExecutions].forEach((f) => f().catch((e) => console.warn(e)));
})();
