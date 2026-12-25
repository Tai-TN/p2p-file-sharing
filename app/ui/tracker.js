/* Giao diện quản trị Tracker: xem swarm, peer (NAT/Signal/Relay), phiên relay, chặn/bỏ chặn peer. */
"use strict";

const admin = { state: null, selected: null, lastLogId: 0 };
const $ = (sel) => document.querySelector(sel);

const relayHistory = new SpeedHistory();
const relayChart = new SpeedChart($("#chart-relay"), { single: true, downLabel: "Relay" });

const TRACKER_NAT_BADGE = {
  open: ["Open", "green"],
  symmetric: ["Symmetric", "red"],
  unknown: ["Cone / Ẩn", "blue"],
  no_stun: ["No STUN", "gray"],
};

function trackerNatPill(nat) {
  if (!nat) return `<span class="muted">—</span>`;
  const [label, color] = TRACKER_NAT_BADGE[nat] || [nat, "gray"];
  return `<span class="pill ${color}">${esc(label)}</span>`;
}

async function poll() {
  try {
    admin.state = await api("get_state", admin.lastLogId);
    const logs = admin.state.logs;
    if (logs.length) admin.lastLogId = logs[logs.length - 1].id;
    const relayRate = admin.state.stats?.relay?.rate || 0;
    relayHistory.add("relay", Date.now(), relayRate, 0);
    render();
  } catch (e) {
    console.error(e);
  } finally {
    setTimeout(poll, 1000);
  }
}

function render() {
  const st = admin.state;
  if (!st) return;
  const swarms = st.state.swarms;

  // Thanh trên cùng
  const dot = $("#run-dot"), text = $("#run-text"), toggle = $("#btn-toggle");
  if (st.running) {
    dot.className = "dot ok";
    text.textContent = `Đang chạy ${st.host}:${st.port} · ${fmtDuration(st.uptime)}`;
    setHtml(toggle, `${icon("stop")}Dừng`);
    $("#port-box").classList.add("hidden");
  } else {
    dot.className = "dot bad";
    text.textContent = "Đã dừng";
    setHtml(toggle, `${icon("play")}Chạy`);
    const box = $("#port-box");
    if (box.classList.contains("hidden")) {
      box.classList.remove("hidden");
      $("#port-input").value = st.port;
    }
  }
  setHtml($("#error-box"), st.error
    ? `<div class="notice red" style="margin-bottom:12px">${icon("alert")}<span>${esc(st.error)}</span></div>` : "");

  // Số liệu tổng quan (gộp thêm số liệu Signal / NAT / Relay từ tracker/stats.py)
  const stats = st.stats || {};
  const relay = stats.relay || { sessions: [], max_sessions: 0, rate: 0, total_bytes: 0, opened: 0, rejected: 0, failed: 0 };
  const punch = stats.punch || { requests: 0, offline: 0 };
  const statsPeers = stats.peers || [];
  const peerStatsById = new Map(statsPeers.map((p) => [p.peer_id, p]));

  const allPeers = swarms.flatMap((s) => s.peers);
  const uniquePeers = new Set(allPeers.map((p) => p.peer_id));
  $("#m-swarms").textContent = swarms.length;
  $("#m-peers").textContent = stats.peer_count ?? uniquePeers.size;
  $("#m-roles").textContent = `${swarms.reduce((a, s) => a + s.seeders, 0)} / ${swarms.reduce((a, s) => a + s.leechers, 0)}`;
  const reported = new Set(allPeers.filter((p) => p.reports > 0).map((p) => p.peer_id));
  $("#m-reported").textContent = reported.size;
  $("#m-reported").style.color = reported.size ? "var(--bad)" : "";

  $("#m-signal").textContent = stats.signal_count ?? 0;
  $("#m-relay-sessions").textContent = `${relay.sessions.length} / ${relay.max_sessions || 0}`;
  $("#m-relay-rate").textContent = fmtRate(relay.rate || 0);
  $("#m-relay-bytes").textContent = fmtBytes(relay.total_bytes || 0);

  relayChart.update("Băng thông Relay trực tiếp", relayHistory.get("relay"), Date.now());

  // Danh sách swarm
  if (!swarms.some((s) => s.info_hash === admin.selected)) admin.selected = swarms.length ? swarms[0].info_hash : null;
  setHtml($("#swarm-list"), swarms.length
    ? `<div class="tr head swarm-grid"><span>File</span><span>Peer</span><span>Seed</span><span>Leech</span></div>` +
      swarms.map((s) => `
        <div class="tr clickable swarm-grid small ${s.info_hash === admin.selected ? "selected" : ""}" data-swarm="${s.info_hash}">
          <span class="ellipsis" title="${esc(s.name)}">${esc(s.name)}</span>
          <span>${s.peers.length}</span><span>${s.seeders}</span><span>${s.leechers}</span>
        </div>`).join("")
    : `<div class="empty small">Chưa có peer nào announce lên tracker.</div>`);

  // Peer trong swarm đang chọn (bổ sung Public IP, NAT type, trạng thái Signal và lưu lượng Relay)
  const swarm = swarms.find((s) => s.info_hash === admin.selected);
  if (swarm) {
    $("#peers-title").textContent = `Peer trong ${swarm.name}`;
    $("#peers-hash").textContent = `${swarm.info_hash.slice(0, 12)}…`;
    setHtml($("#peer-list"),
      `<div class="tr head tpeer-grid-rich"><span>Peer</span><span>Public / LAN</span><span>NAT &amp; Signal</span><span>Relay</span><span>Tiến độ</span><span>Lần cuối</span><span></span></div>` +
      swarm.peers.map((p) => {
        const ps = peerStatsById.get(p.peer_id);
        const late = p.last_seen_ago > 60;
        const lanAddr = `${p.ip}:${p.port}`;
        const pubIp = ps?.public_ip || p.public_ip || "";
        const addrHtml = pubIp && pubIp !== p.ip
          ? `<div class="cell-stack"><span class="mono tiny ellipsis" title="Public IP: ${esc(pubIp)}">${esc(pubIp)}</span><span class="mono tiny muted ellipsis" title="LAN: ${esc(lanAddr)}">${esc(lanAddr)}</span></div>`
          : `<span class="mono tiny ellipsis" title="${esc(lanAddr)}">${esc(lanAddr)}</span>`;
        const sigOnline = ps && ps.signal_seconds != null;
        const natSigHtml = `<div class="cell-stack"><span>${trackerNatPill(ps?.nat || "")}</span><span class="tiny ${sigOnline ? "" : "muted"}" style="${sigOnline ? "color:var(--ok)" : ""}" title="${sigOnline ? `Signal nối ${fmtDuration(ps.signal_seconds)}` : "Peer có announce nhưng chưa mở Signal Channel"}">${sigOnline ? "● Signal" : "○ Chưa nối Signal"}</span></div>`;
        const relayBytes = ps?.relay_bytes || 0;
        const relayRate = ps?.relay_rate || 0;
        const relayHtml = relayBytes || relayRate
          ? `<div class="cell-stack"><span class="tiny">${fmtBytes(relayBytes)}</span>${relayRate > 0 ? `<span class="tiny" style="color:var(--accent)">${fmtRate(relayRate)}</span>` : ""}</div>`
          : `<span class="muted tiny">—</span>`;
        return `<div class="tr tpeer-grid-rich small ${p.reports ? "flagged" : ""}">
          <span class="ellipsis" title="${esc(p.peer_id)}">${esc(p.peer_id)}${p.reports ? ` <span class="pill red" title="Số peer báo lỗi">${p.reports} báo lỗi</span>` : ""}</span>
          ${addrHtml}
          ${natSigHtml}
          ${relayHtml}
          <span>${p.is_seeder ? `<span class="pill green">Seeder</span>`
            : `<div class="bar"><div style="width:${p.progress}%"></div></div><span class="tiny sec">${p.progress}%</span>`}</span>
          <span class="${late ? "" : "sec"}" style="${late ? "color:var(--bad)" : ""}">${fmtDuration(p.last_seen_ago)}</span>
          <span class="row-flex" style="gap:4px">
            <button class="btn icon" data-act="remove" data-peer="${esc(p.peer_id)}" title="Xóa khỏi swarm" aria-label="Xóa ${esc(p.peer_id)} khỏi swarm">${icon("userx")}</button>
            <button class="btn icon danger" data-act="block" data-peer="${esc(p.peer_id)}" data-ip="${esc(p.ip)}" title="Chặn peer" aria-label="Chặn ${esc(p.peer_id)}">${icon("ban")}</button>
          </span>
        </div>`;
      }).join(""));
  } else if (statsPeers.length) {
    // Có peer đã mở Signal Channel nhưng chưa announce swarm nào.
    $("#peers-title").textContent = `Peer kết nối Signal (${statsPeers.length})`;
    $("#peers-hash").textContent = "";
    setHtml($("#peer-list"),
      `<div class="tr head tpeer-grid-signal"><span>Peer</span><span>Public IP</span><span>UDP / NAT</span><span>Signal</span><span>Relay</span></div>` +
      statsPeers.map((ps) => `<div class="tr tpeer-grid-signal small">
        <span class="ellipsis" title="${esc(ps.peer_id)}">${esc(ps.peer_id)}</span>
        <span class="mono tiny ellipsis">${esc(ps.public_ip || ps.lan_ip || "—")}</span>
        <span class="cell-stack">${trackerNatPill(ps.nat)}<span class="mono tiny muted ellipsis">${esc(ps.udp || "—")}</span></span>
        <span class="tiny" style="color:var(--ok)">${ps.signal_seconds != null ? fmtDuration(ps.signal_seconds) : "—"}</span>
        <span class="tiny">${ps.relay_bytes ? fmtBytes(ps.relay_bytes) : "—"}</span>
      </div>`).join(""));
  } else {
    $("#peers-title").textContent = "Peer";
    $("#peers-hash").textContent = "";
    setHtml($("#peer-list"), `<div class="empty small">Chọn một file ở bên trái.</div>`);
  }

  // Phiên Relay đang chạy
  const punchNote = punch.requests ? ` · Punch: ${punch.requests} (${punch.offline} offline)` : "";
  $("#relay-summary").textContent = `Đã mở: ${relay.opened} · Từ chối: ${relay.rejected} · Lỗi: ${relay.failed}${punchNote}`;
  setHtml($("#relay-list"), relay.sessions.length
    ? `<div class="tr head relay-grid"><span>Kết nối</span><span>File</span><span>Tốc độ</span><span>Đã chuyển</span><span>Thời gian</span></div>` +
      relay.sessions.map((s) => `<div class="tr relay-grid small">
        <span class="ellipsis" title="${esc(s.requester)} ↔ ${esc(s.target)}">${esc(s.requester)} <span class="muted">↔</span> ${esc(s.target)}</span>
        <span class="ellipsis" title="${esc(s.file || s.info_hash)}">${esc(s.file || s.info_hash)}</span>
        <span style="color:var(--accent)">${fmtRate(s.rate || 0)}</span>
        <span>${fmtBytes(s.bytes || 0)}</span>
        <span class="sec">${s.seconds != null ? fmtDuration(s.seconds) : "đang nối…"}</span>
      </div>`).join("")
    : `<div class="empty small">Chưa có phiên Relay nào đang chạy.</div>`);

  // Danh sách chặn
  const blocked = [
    ...st.state.blocked_peer_ids.map((id) => ["Peer", id, "peer"]),
    ...st.state.blocked_ips.map((ip) => ["IP", ip, "ip"]),
  ];
  setHtml($("#block-list"), blocked.length
    ? blocked.map(([kind, value, type]) => `
        <div class="tr block-grid small">
          <span class="pill ${type === "ip" ? "amber" : "red"}">${kind}</span>
          <span class="mono ellipsis">${esc(value)}</span>
          <button class="btn sm" data-act="unblock" data-type="${type}" data-value="${esc(value)}">Bỏ chặn</button>
        </div>`).join("")
    : `<div class="empty small">Chưa chặn peer nào.</div>`);

  // Hoạt động gần đây
  const events = st.state.events;
  setHtml($("#events"), events.length
    ? events.map((ev) => `<div><span class="muted">${fmtClock(ev.time)}</span> <span class="lv lv-${ev.kind}">${ev.kind}</span> ${esc(ev.text)}</div>`).join("")
    : `<div class="muted">Chưa có hoạt động nào.</div>`);
}

document.addEventListener("click", async (e) => {
  const row = e.target.closest("[data-swarm]");
  if (row) { admin.selected = row.dataset.swarm; render(); return; }

  const btn = e.target.closest("[data-act]");
  if (!btn) return;
  const act = btn.dataset.act;

  if (act === "remove") {
    const peer = btn.dataset.peer;
    const res = await confirmDialog({
      title: `Xóa ${peer} khỏi swarm?`,
      body: "Peer sẽ biến mất khỏi danh sách nhưng có thể quay lại ở lần announce tiếp theo. Dùng Chặn nếu muốn chặn hẳn.",
      okText: "Xóa",
    });
    if (!res.ok) return;
    const r = await api("remove_peer", admin.selected, peer);
    toast(r.ok ? `Đã xóa ${peer}` : r.error, r.ok ? "" : "bad");
  } else if (act === "block") {
    const peer = btn.dataset.peer, ip = btn.dataset.ip;
    const res = await confirmDialog({
      title: `Chặn ${peer}?`,
      body: "Peer bị gỡ khỏi mọi swarm, không thể announce lại và không nhận được danh sách peer.",
      okText: "Chặn",
      danger: true,
      checkbox: { label: `Chặn luôn địa chỉ IP ${ip} (mọi peer từ máy này)`, checked: false },
    });
    if (!res.ok) return;
    const r = await api("block_peer", peer, res.checked ? ip : "");
    toast(r.ok ? `Đã chặn ${peer}` : r.error, r.ok ? "" : "bad");
  } else if (act === "unblock") {
    const type = btn.dataset.type, value = btn.dataset.value;
    const r = await api("unblock", type === "peer" ? value : "", type === "ip" ? value : "");
    toast(r.ok ? `Đã bỏ chặn ${value}` : r.error, r.ok ? "" : "bad");
  }
  admin.state = await api("get_state", admin.lastLogId);
  render();
});

$("#btn-toggle").addEventListener("click", async () => {
  if (!admin.state) return;
  if (admin.state.running) {
    const res = await confirmDialog({
      title: "Dừng tracker?",
      body: "Peer sẽ không tìm được nhau cho đến khi tracker chạy lại. Danh sách swarm hiện tại được giữ nguyên.",
      okText: "Dừng",
      danger: true,
    });
    if (!res.ok) return;
    await api("stop_server");
  } else {
    const r = await api("start_server", $("#port-input").value);
    if (!r.ok) toast(r.error, "bad");
  }
  admin.state = await api("get_state", admin.lastLogId);
  render();
});

window.addEventListener("resize", () => admin.state && render());

fillIcons();
poll();
