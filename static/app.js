const $ = selector => document.querySelector(selector);
const names = ids => ids.map(id => `S${id + 1}`).join(", ") || "rỗng";
const versions = ids => ids.map(id => `v${id}`).join(", ") || "∅";
let state = null;
let busy = false;

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function notice(text, error = false) {
  $("#notice").textContent = text;
  $("#notice").dataset.error = error;
}

function displayValue(record) {
  return record.deleted ? "Đã xóa (tombstone)" : record.version === 0 ? "Chưa có dữ liệu" : record.value;
}

function renderReplicas() {
  $("#replicas").replaceChildren();
  state.replicas.forEach(replica => {
    const card = element("div", undefined, "replica");
    card.dataset.online = replica.online;
    card.dataset.selected = replica.id === Number($("#replica").value);
    const pick = element("button", `S${replica.id + 1}`, "pick");
    pick.type = "button";
    pick.addEventListener("click", () => { $("#replica").value = replica.id; renderReplicas(); });
    const toggle = element("button", replica.online ? "Tắt" : "Bật", "secondary toggle");
    toggle.type = "button";
    toggle.addEventListener("click", () => action({ action: "toggle", replica: replica.id }));
    card.append(pick, element("p", `v${replica.version}`, "version"), element("p", displayValue(replica), "value"),
      element("small", replica.online ? "Đang bật" : "Đã tắt"),
      element("small", `Đã áp dụng: ${versions(replica.applied)}`), toggle);
    if (replica.pending.length) card.append(element("small", `Chờ phụ thuộc: ${versions(replica.pending)}`));
    $("#replicas").append(card);
  });
}

function render(next) {
  state = next;
  $("#converged").textContent = state.converged ? "Replica online đã hội tụ" : "Replica đang khác nhau";
  $("#read-quorum").value = state.read;
  $("#write-quorum").value = state.write;
  $("#policy").value = state.policy;
  renderReplicas();
  $("#quorum-check").replaceChildren();
  $("#quorum-check").append(element("strong", "Điều kiện giao quorum · N = 5"));
  $("#quorum-check").append(
    element("p", `R + W = ${state.read + state.write} ${state.quorum.read_write ? ">" : "≤"} 5 · ${state.quorum.read_write ? "Đạt" : "Không đạt"}`,
      state.quorum.read_write ? "pass" : "fail"),
    element("p", `W = ${state.write} ${state.quorum.write_write ? ">" : "≤"} 2,5 · ${state.quorum.write_write ? "Đạt" : "Không đạt"}`,
      state.quorum.write_write ? "pass" : "fail"));
  $("#sessions").replaceChildren();
  for (const [client, session] of Object.entries(state.sessions)) {
    const card = element("div", undefined, "session");
    card.append(element("strong", client), element("p", `Đã đọc: ${versions(session.read)}`), element("p", `Đã ghi: ${versions(session.write)}`));
    $("#sessions").append(card);
  }
  $("#gossip-round").textContent = `Đã chạy ${state.round} vòng gossip.`;
  $("#last").replaceChildren();
  if (state.last) {
    const result = state.last;
    $("#last").append(element("p", `${result.client} · ${result.kind.toUpperCase()} · v${result.version}: ${displayValue(result)}`),
      element("p", `Replica trả phiếu: ${names(result.replicas)}.`),
      element("p", `Phụ thuộc phiên: ${versions(result.dependencies)}.`));
    if (result.kind === "read") $("#last").append(element("p", `Giao với nhóm ghi gần nhất: ${names(result.overlap)}.`));
    result.warnings.forEach(warning => $("#last").append(element("p", warning, "warning")));
  } else {
    $("#last").append(element("p", "Chạy ví dụ hoặc tự đọc/ghi để quan sát dữ liệu.", "hint"));
  }
  $("#logs").replaceChildren();
  state.logs.slice().reverse().forEach(entry => {
    const line = element("div", undefined, "log-entry");
    line.dataset.kind = entry.kind;
    line.append(element("strong", `#${entry.number} · ${entry.kind}`), element("span", entry.message));
    $("#logs").append(line);
  });
}

function openTab(name) {
  document.querySelectorAll('[role="tab"]').forEach(tab => {
    const selected = tab.id === `tab-${name}`;
    tab.setAttribute("aria-selected", selected);
    tab.tabIndex = selected ? 0 : -1;
    document.getElementById(tab.getAttribute("aria-controls")).hidden = !selected;
  });
  $(".tab-content").scrollTop = 0;
}

async function action(data) {
  if (busy) return;
  busy = true;
  document.querySelectorAll("button, select, input").forEach(node => { node.disabled = true; });
  try {
    const response = await fetch("/api/action", { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(data) });
    const result = await response.json();
    if (result.state) {
      if (data.action === "reset") {
        $("#client").value = "C1";
        $("#replica").value = "0";
        $("#source").value = "0";
        $("#target").value = "1";
      }
      if (data.action === "demo" && result.state.last) {
        $("#client").value = result.state.last.client;
        $("#replica").value = result.state.last.start;
      }
      render(result.state);
    }
    notice(result.message, !response.ok);
    if (["read", "write", "delete", "demo"].includes(data.action)) openTab("log");
  } catch (error) { notice(`Không kết nối được backend. ${error.message}`, true); }
  finally {
    busy = false;
    document.querySelectorAll("button, select, input").forEach(node => { node.disabled = false; });
  }
}

const target = () => ({ client: $("#client").value, replica: Number($("#replica").value) });
$("#operation-form").addEventListener("submit", event => { event.preventDefault(); action({ action: "write", ...target(), value: $("#value").value }); });
$("#read").addEventListener("click", () => action({ action: "read", ...target() }));
$("#delete").addEventListener("click", () => action({ action: "delete", ...target() }));
$("#run-demo").addEventListener("click", () => action({ action: "demo", scenario: $("#scenario").value }));
$("#gossip").addEventListener("click", () => action({ action: "gossip" }));
$("#reset").addEventListener("click", () => action({ action: "reset" }));
$("#replica").addEventListener("change", () => { if (state) renderReplicas(); });
$("#config-form").addEventListener("submit", event => { event.preventDefault(); action({ action: "configure", read: Number($("#read-quorum").value), write: Number($("#write-quorum").value), policy: $("#policy").value }); });
$("#sync-form").addEventListener("submit", event => { event.preventDefault(); action({ action: "sync", source: Number($("#source").value), target: Number($("#target").value), mode: $("#sync-mode").value }); });
const tabs = [...document.querySelectorAll('[role="tab"]')];
tabs.forEach((tab, index) => {
  tab.addEventListener("click", () => openTab(tab.id.replace("tab-", "")));
  tab.addEventListener("keydown", event => {
    if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
    event.preventDefault();
    const next = tabs[(index + (event.key === "ArrowRight" ? 1 : -1) + tabs.length) % tabs.length];
    next.click(); next.focus();
  });
});

async function init() {
  for (let id = 0; id < 5; id++) {
    for (const selector of ["#replica", "#source", "#target"]) {
      const option = element("option", `S${id + 1}`); option.value = id; $(selector).append(option);
    }
    for (const selector of ["#read-quorum", "#write-quorum"]) {
      const option = element("option", id + 1); option.value = id + 1; $(selector).append(option);
    }
  }
  $("#target").value = "1";
  const response = await fetch("/api/state");
  if (!response.ok) throw new Error(`HTTP ${response.status}`);
  render(await response.json());
  notice("Sẵn sàng. Chạy ví dụ “Đọc dữ liệu cũ”, rồi thử “Sửa bằng Read-Your-Writes”.");
}
init().catch(error => notice(`Không kết nối được backend. ${error.message}`, true));
