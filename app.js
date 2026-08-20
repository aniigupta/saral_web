/**
 * Persistent Priority Queue - Client Application Logic (Card Node Visualizer)
 * ===========================================================================
 * Handles REST API interaction, Min-Max Heap Canvas Rendering with crystal-clear card nodes,
 * Real-time WAL stream inspector, responsive dynamic resizing, and animations.
 */

let currentState = {
  items: [],
  size: 0,
  is_empty: true,
  peek_min: null,
  peek_max: null,
  wal_tail: [],
  snapshot_info: {},
};

let filterQuery = "";
let highlightedNodeId = null;

// ============================================================================
// API Client
// ============================================================================

async function fetchState() {
  try {
    const res = await fetch("/api/state");
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    currentState = data;
    renderUI();
  } catch (err) {
    console.error("Failed to fetch state:", err);
    const statusEl = document.getElementById("server-status");
    if (statusEl) {
      statusEl.textContent = "OFFLINE";
      statusEl.style.color = "#f43f5e";
    }
  }
}

async function insertItem(itemId, priority, payload) {
  try {
    let parsedValue = payload;
    if (payload && (payload.startsWith("{") || payload.startsWith("["))) {
      try { parsedValue = JSON.parse(payload); } catch (e) {}
    }

    const res = await fetch("/api/insert", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ item_id: itemId, priority: priority, value: parsedValue }),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Insert failed");
    showToast(`Inserted '${itemId}' (Priority: ${priority})`, "success");
    highlightNode(itemId);
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function extractMin() {
  try {
    const res = await fetch("/api/extract-min", { method: "POST" });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Extract min failed");
    if (data.extracted) {
      showToast(`Extracted Min: '${data.extracted.item_id}' (Priority: ${data.extracted.priority})`, "success");
    } else {
      showToast("Queue is empty.", "info");
    }
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function extractMax() {
  try {
    const res = await fetch("/api/extract-max", { method: "POST" });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Extract max failed");
    if (data.extracted) {
      showToast(`Extracted Max: '${data.extracted.item_id}' (Priority: ${data.extracted.priority})`, "success");
    } else {
      showToast("Queue is empty.", "info");
    }
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function peekMin() {
  try {
    const res = await fetch("/api/peek-min", { method: "POST" });
    const data = await res.json();
    if (data.item) {
      showToast(`Peek Min: '${data.item.item_id}' (Priority: ${data.item.priority})`, "info");
      highlightNode(data.item.item_id);
    } else {
      showToast("Queue is empty.", "info");
    }
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function peekMax() {
  try {
    const res = await fetch("/api/peek-max", { method: "POST" });
    const data = await res.json();
    if (data.item) {
      showToast(`Peek Max: '${data.item.item_id}' (Priority: ${data.item.priority})`, "info");
      highlightNode(data.item.item_id);
    } else {
      showToast("Queue is empty.", "info");
    }
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function updateItem(itemId, newPriority, newPayload) {
  try {
    let parsedValue = newPayload;
    if (newPayload && (newPayload.startsWith("{") || newPayload.startsWith("["))) {
      try { parsedValue = JSON.parse(newPayload); } catch (e) {}
    }

    const res = await fetch("/api/update", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ item_id: itemId, priority: newPriority, value: parsedValue }),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Update failed");
    showToast(`Updated '${itemId}' (New Priority: ${newPriority})`, "success");
    highlightNode(itemId);
    closeUpdateModal();
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function deleteItem(itemId) {
  try {
    const res = await fetch("/api/delete", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ item_id: itemId }),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Delete failed");
    showToast(`Deleted item '${itemId}'`, "info");
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function clearAll() {
  if (!confirm("Are you sure you want to clear all items in the persistent queue?")) return;
  try {
    const res = await fetch("/api/clear", { method: "POST" });
    const data = await res.json();
    showToast("Cleared all items from queue.", "info");
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function compactSnapshot() {
  try {
    const res = await fetch("/api/compact", { method: "POST" });
    const data = await res.json();
    showToast("Atomic snapshot compacted & WAL truncated!", "success");
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function simulateCrash() {
  try {
    showToast("Simulating server crash & re-hydrating from WAL...", "info");
    const res = await fetch("/api/simulate-crash", { method: "POST" });
    const data = await res.json();
    showToast("Queue successfully re-hydrated from WAL disk records!", "success");
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

async function seedScenario(scenarioName) {
  try {
    const res = await fetch("/api/seed", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ scenario: scenarioName }),
    });
    const data = await res.json();
    showToast(`Loaded '${scenarioName}' preset successfully!`, "success");
    currentState = data.state;
    renderUI();
  } catch (err) {
    showToast(err.message, "error");
  }
}

function highlightNode(itemId) {
  highlightedNodeId = itemId;
  renderHeapCanvas();
  setTimeout(() => {
    highlightedNodeId = null;
    renderHeapCanvas();
  }, 2500);
}

// ============================================================================
// UI Rendering
// ============================================================================

function renderUI() {
  // 1. Header Metrics
  document.getElementById("stat-size").textContent = currentState.size;
  document.getElementById("items-count-badge").textContent = currentState.size;

  if (currentState.peek_min) {
    document.getElementById("stat-peek-min").textContent = `${currentState.peek_min.item_id} (${currentState.peek_min.priority})`;
  } else {
    document.getElementById("stat-peek-min").textContent = "None";
  }

  if (currentState.peek_max) {
    document.getElementById("stat-peek-max").textContent = `${currentState.peek_max.item_id} (${currentState.peek_max.priority})`;
  } else {
    document.getElementById("stat-peek-max").textContent = "None";
  }

  // 2. Snapshot & WAL Status
  const snapInfo = currentState.snapshot_info;
  const snapStatusText = document.getElementById("snap-status-text");
  const snapItemCount = document.getElementById("snap-item-count");
  if (snapInfo && snapInfo.exists) {
    snapStatusText.textContent = "Synced";
    snapStatusText.style.color = "#10b981";
    snapItemCount.textContent = `${snapInfo.item_count} items (${(snapInfo.size_bytes / 1024).toFixed(1)} KB)`;
  } else {
    snapStatusText.textContent = "WAL Only";
    snapStatusText.style.color = "#06b6d4";
    snapItemCount.textContent = "0 items";
  }

  // 3. Render WAL Log
  renderWAL();

  // 4. Render Items Grid
  renderItemsGrid();

  // 5. Render Heap Tree Canvas
  renderHeapCanvas();
}

function renderWAL() {
  const container = document.getElementById("wal-log-stream");
  container.innerHTML = "";

  if (!currentState.wal_tail || currentState.wal_tail.length === 0) {
    container.innerHTML = `<div style="color:var(--text-muted); padding:10px; text-align:center;">No recent WAL records.</div>`;
    return;
  }

  currentState.wal_tail.forEach(record => {
    const row = document.createElement("div");
    row.className = "wal-row";

    const header = document.createElement("div");
    header.className = "wal-header-row";

    const badge = document.createElement("span");
    const op = record.op || "LOG";
    badge.className = `wal-op-badge op-${op}`;
    badge.textContent = op;

    const chk = document.createElement("span");
    chk.className = "wal-chk";
    chk.textContent = record.checksum ? `CRC: 0x${record.checksum}` : "";

    header.appendChild(badge);
    header.appendChild(chk);

    const summary = document.createElement("div");
    summary.className = "wal-data-summary";
    summary.textContent = record.data ? JSON.stringify(record.data) : record.raw || "";

    row.appendChild(header);
    row.appendChild(summary);
    container.appendChild(row);
  });
}

function renderItemsGrid() {
  const container = document.getElementById("items-grid");
  container.innerHTML = "";

  let filtered = currentState.items || [];
  if (filterQuery.trim()) {
    const q = filterQuery.toLowerCase();
    filtered = filtered.filter(item => {
      const matchId = String(item.item_id).toLowerCase().includes(q);
      const matchVal = item.value ? JSON.stringify(item.value).toLowerCase().includes(q) : false;
      return matchId || matchVal;
    });
  }

  if (filtered.length === 0) {
    container.innerHTML = `<div style="grid-column: 1/-1; text-align:center; padding:25px; color:var(--text-muted); font-size:0.8rem;">No items match filter criteria.</div>`;
    return;
  }

  filtered.forEach(item => {
    const card = document.createElement("div");
    card.className = "item-card";
    if (highlightedNodeId === item.item_id) {
      card.style.borderColor = "var(--primary)";
      card.style.boxShadow = "0 0 16px rgba(99, 102, 241, 0.5)";
    }

    const header = document.createElement("div");
    header.className = "item-card-header";

    const title = document.createElement("span");
    title.className = "item-card-id";
    title.textContent = item.item_id;
    title.title = item.item_id;

    const badge = document.createElement("span");
    badge.className = "item-priority-badge";
    badge.textContent = `P: ${item.priority}`;

    header.appendChild(title);
    header.appendChild(badge);
    card.appendChild(header);

    if (item.value !== null && item.value !== undefined) {
      const payload = document.createElement("div");
      payload.className = "item-payload";
      payload.textContent = typeof item.value === "object" ? JSON.stringify(item.value, null, 2) : String(item.value);
      card.appendChild(payload);
    }

    const actions = document.createElement("div");
    actions.className = "item-actions";

    const btnEdit = document.createElement("button");
    btnEdit.className = "btn-card-action";
    btnEdit.textContent = "Edit";
    btnEdit.onclick = () => openUpdateModal(item);

    const btnDel = document.createElement("button");
    btnDel.className = "btn-card-action btn-del";
    btnDel.textContent = "Delete";
    btnDel.onclick = () => deleteItem(item.item_id);

    actions.appendChild(btnEdit);
    actions.appendChild(btnDel);
    card.appendChild(actions);

    container.appendChild(card);
  });
}

// ============================================================================
// Canvas Min-Max Heap Tree Visualizer (Sleek Card Capsule Nodes)
// ============================================================================

function drawRoundedRect(ctx, x, y, width, height, radius) {
  ctx.beginPath();
  ctx.moveTo(x + radius, y);
  ctx.lineTo(x + width - radius, y);
  ctx.quadraticCurveTo(x + width, y, x + width, y + radius);
  ctx.lineTo(x + width, y + height - radius);
  ctx.quadraticCurveTo(x + width, y + height, x + width - radius, y + height);
  ctx.lineTo(x + radius, y + height);
  ctx.quadraticCurveTo(x, y + height, x, y + height - radius);
  ctx.lineTo(x, y + radius);
  ctx.quadraticCurveTo(x, y, x + radius, y);
  ctx.closePath();
}

function renderHeapCanvas() {
  const canvas = document.getElementById("heapCanvas");
  if (!canvas) return;
  const ctx = canvas.getContext("2d");
  const emptyNotice = document.getElementById("empty-state-notice");

  const items = currentState.items || [];
  const n = items.length;

  if (n === 0) {
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    if (emptyNotice) emptyNotice.classList.remove("hidden");
    return;
  }
  if (emptyNotice) emptyNotice.classList.add("hidden");

  // Dynamically calculate canvas dimensions
  const container = canvas.parentElement;
  const containerWidth = container ? container.clientWidth : 900;
  const maxDepth = Math.floor(Math.log2(n)) + 1;
  const desiredHeight = Math.max(340, maxDepth * 105 + 40);
  const desiredWidth = Math.max(containerWidth, 850);

  if (canvas.height !== desiredHeight || canvas.width !== desiredWidth) {
    canvas.height = desiredHeight;
    canvas.width = desiredWidth;
  }

  ctx.clearRect(0, 0, canvas.width, canvas.height);

  // Compute node card positions
  const cardWidth = 140;
  const cardHeight = 48;
  const positions = [];

  for (let i = 0; i < n; i++) {
    const level = Math.floor(Math.log2(i + 1));
    const nodesInLevel = Math.pow(2, level);
    const indexInLevel = i - (nodesInLevel - 1);

    const centerY = 45 + level * 95;
    const levelWidth = canvas.width / (nodesInLevel + 1);
    const centerX = levelWidth * (indexInLevel + 1);
    positions.push({
      x: centerX,
      y: centerY,
      w: cardWidth,
      h: cardHeight,
      level: level,
    });
  }

  // 1. Draw Connecting Lines (Bottom of parent to Top of child)
  for (let i = 0; i < n; i++) {
    const left = 2 * i + 1;
    const right = 2 * i + 2;

    if (left < n) {
      drawTreeConnection(ctx, positions[i], positions[left]);
    }
    if (right < n) {
      drawTreeConnection(ctx, positions[i], positions[right]);
    }
  }

  // 2. Draw Node Cards (Encapsulating Priority + Item ID with zero line collisions)
  for (let i = 0; i < n; i++) {
    const item = items[i];
    const pos = positions[i];
    const isMinLevel = pos.level % 2 === 0;
    const isHighlighted = highlightedNodeId === item.item_id;

    drawNodeCard(ctx, pos, item, isMinLevel, isHighlighted);
  }
}

function drawTreeConnection(ctx, p1, p2) {
  const startX = p1.x;
  const startY = p1.y + p1.h / 2;
  const endX = p2.x;
  const endY = p2.y - p2.h / 2;
  const midY = (startY + endY) / 2;

  ctx.beginPath();
  ctx.moveTo(startX, startY);
  ctx.bezierCurveTo(startX, midY, endX, midY, endX, endY);
  ctx.strokeStyle = "rgba(148, 163, 184, 0.4)";
  ctx.lineWidth = 2;
  ctx.stroke();
}

function drawNodeCard(ctx, pos, item, isMinLevel, isHighlighted) {
  const cardX = pos.x - pos.w / 2;
  const cardY = pos.y - pos.h / 2;

  // Highlight Glow
  if (isHighlighted) {
    ctx.save();
    ctx.shadowColor = "rgba(99, 102, 241, 0.8)";
    ctx.shadowBlur = 18;
    drawRoundedRect(ctx, cardX - 4, cardY - 4, pos.w + 8, pos.h + 8, 12);
    ctx.fillStyle = "rgba(99, 102, 241, 0.25)";
    ctx.fill();
    ctx.restore();
  }

  // Card Background
  drawRoundedRect(ctx, cardX, cardY, pos.w, pos.h, 10);
  ctx.fillStyle = "#0c0f17";
  ctx.fill();

  // Card Border & Level Glow
  if (isMinLevel) {
    ctx.strokeStyle = isHighlighted ? "#22d3ee" : "#06b6d4";
    ctx.lineWidth = 2;
  } else {
    ctx.strokeStyle = isHighlighted ? "#c084fc" : "#a855f7";
    ctx.lineWidth = 2;
  }
  ctx.stroke();

  // Top Row: Level Tag Badge + Priority
  const tagText = isMinLevel ? "MIN" : "MAX";
  const tagColor = isMinLevel ? "#06b6d4" : "#a855f7";
  const tagBg = isMinLevel ? "rgba(6, 182, 212, 0.18)" : "rgba(168, 85, 247, 0.18)";

  // Mini Level Badge Pill (Top Left inside card)
  const pillX = cardX + 8;
  const pillY = cardY + 7;
  const pillW = 28;
  const pillH = 14;
  drawRoundedRect(ctx, pillX, pillY, pillW, pillH, 4);
  ctx.fillStyle = tagBg;
  ctx.fill();
  ctx.strokeStyle = tagColor;
  ctx.lineWidth = 0.8;
  ctx.stroke();

  ctx.fillStyle = tagColor;
  ctx.font = "600 8.5px 'Plus Jakarta Sans', sans-serif";
  ctx.textAlign = "center";
  ctx.textBaseline = "middle";
  ctx.fillText(tagText, pillX + pillW / 2, pillY + pillH / 2 + 0.5);

  // Priority Value (Top Right inside card)
  ctx.fillStyle = "#ffffff";
  ctx.font = "600 12px 'Fira Code', monospace";
  ctx.textAlign = "right";
  ctx.textBaseline = "middle";
  ctx.fillText(`P: ${item.priority}`, cardX + pos.w - 10, pillY + pillH / 2);

  // Divider Line inside card
  ctx.beginPath();
  ctx.moveTo(cardX + 8, cardY + 25);
  ctx.lineTo(cardX + pos.w - 8, cardY + 25);
  ctx.strokeStyle = "rgba(255, 255, 255, 0.08)";
  ctx.lineWidth = 1;
  ctx.stroke();

  // Bottom Row: Item ID (Crisp, High Visibility)
  const fullId = String(item.item_id);
  const displayId = fullId.length > 15 ? fullId.slice(0, 13) + ".." : fullId;

  ctx.fillStyle = isMinLevel ? "#67e8f9" : "#e9d5ff";
  ctx.font = "500 10.5px 'Plus Jakarta Sans', sans-serif";
  ctx.textAlign = "left";
  ctx.textBaseline = "middle";
  ctx.fillText(displayId, cardX + 10, cardY + 36);
}

// ============================================================================
// Modal & Toast Controls
// ============================================================================

function openUpdateModal(item) {
  document.getElementById("modal-item-id-hidden").value = item.item_id;
  document.getElementById("modal-item-id-display").value = item.item_id;
  document.getElementById("modal-priority").value = item.priority;
  document.getElementById("modal-payload").value = item.value ? (typeof item.value === "object" ? JSON.stringify(item.value, null, 2) : item.value) : "";
  document.getElementById("modal-update").classList.remove("hidden");
}

function closeUpdateModal() {
  document.getElementById("modal-update").classList.add("hidden");
}

function showToast(message, type = "info") {
  const container = document.getElementById("toast-container");
  const toast = document.createElement("div");
  toast.className = `toast toast-${type}`;
  toast.textContent = message;

  container.appendChild(toast);
  setTimeout(() => {
    toast.style.opacity = "0";
    toast.style.transform = "translateX(40px)";
    toast.style.transition = "all 0.2s ease";
    setTimeout(() => toast.remove(), 250);
  }, 3000);
}

// ============================================================================
// Event Listeners & Startup
// ============================================================================

document.addEventListener("DOMContentLoaded", () => {
  // Insert form
  document.getElementById("insert-form").addEventListener("submit", (e) => {
    e.preventDefault();
    const itemId = document.getElementById("input-item-id").value.trim();
    const priority = parseFloat(document.getElementById("input-priority").value);
    const payload = document.getElementById("input-payload").value.trim();
    if (itemId && !isNaN(priority)) {
      insertItem(itemId, priority, payload);
      document.getElementById("input-item-id").value = "";
      document.getElementById("input-payload").value = "";
    }
  });

  // Extract Buttons
  document.getElementById("btn-extract-min").addEventListener("click", extractMin);
  document.getElementById("btn-extract-max").addEventListener("click", extractMax);
  document.getElementById("btn-peek-min").addEventListener("click", peekMin);
  document.getElementById("btn-peek-max").addEventListener("click", peekMax);

  // Durability buttons
  document.getElementById("btn-simulate-crash").addEventListener("click", simulateCrash);
  document.getElementById("btn-compact").addEventListener("click", compactSnapshot);
  document.getElementById("btn-clear-all").addEventListener("click", clearAll);

  // Update Modal form
  document.getElementById("update-form").addEventListener("submit", (e) => {
    e.preventDefault();
    const itemId = document.getElementById("modal-item-id-hidden").value;
    const priority = parseFloat(document.getElementById("modal-priority").value);
    const payload = document.getElementById("modal-payload").value.trim();
    updateItem(itemId, priority, payload);
  });

  // Search filter input
  document.getElementById("filter-input").addEventListener("input", (e) => {
    filterQuery = e.target.value;
    renderItemsGrid();
  });

  // Responsive window resize
  window.addEventListener("resize", () => {
    renderHeapCanvas();
  });

  // Initial Fetch & Auto polling every 2 seconds
  fetchState();
  setInterval(fetchState, 2000);
});
