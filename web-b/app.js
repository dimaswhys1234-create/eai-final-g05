(() => {
  const API_BASE = "http://localhost:8002";
  const STORAGE_KEY = "eai_g05_app_b_operator_session";
  const POLL_INTERVAL_MS = 3000;

  const state = {
    token: null,
    operator: null,
    assets: [],
    loans: [],
    summary: null,
    health: null,
    selectedTransactionId: "",
    activeTab: "overview",
    pollTimer: null,
  };

  const el = (id) => document.getElementById(id);

  function escapeHtml(value) {
    return String(value ?? "")
      .replaceAll("&", "&amp;")
      .replaceAll("<", "&lt;")
      .replaceAll(">", "&gt;")
      .replaceAll('"', "&quot;")
      .replaceAll("'", "&#39;");
  }

  function formatDateTime(iso) {
    if (!iso) return "-";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso);
    return d.toLocaleString("id-ID", {
      dateStyle: "medium",
      timeStyle: "medium",
    });
  }

  function showAlert(node, htmlMessage, kind = "error") {
    if (!htmlMessage) {
      node.classList.add("hidden");
      node.innerHTML = "";
      return;
    }
    node.className = `alert alert-${kind}`;
    node.innerHTML = htmlMessage;
    node.classList.remove("hidden");
  }

  function extractErrorMessage(data, statusCode) {
    if (!data) return `Permintaan gagal (HTTP ${statusCode}).`;
    const code = data.error_code ? `[${data.error_code}] ` : "";
    const msg = data.message || data.detail || `Permintaan gagal (HTTP ${statusCode}).`;
    return `${code}${msg}`;
  }

  async function apiFetch(path, options = {}) {
    const headers = new Headers(options.headers || {});
    if (state.token && !headers.has("Authorization")) {
      headers.set("Authorization", `Bearer ${state.token}`);
    }
    if (options.body && !headers.has("Content-Type")) {
      headers.set("Content-Type", "application/json");
    }

    let response;
    try {
      response = await fetch(`${API_BASE}${path}`, {
        ...options,
        headers,
      });
    } catch (_networkErr) {
      throw new Error(
        `Tidak dapat terhubung ke backend Aplikasi B (${API_BASE}). Pastikan container app-b berjalan.`
      );
    }

    let body = null;
    try {
      body = await response.json();
    } catch (_jsonErr) {
      body = null;
    }

    if (!response.ok) {
      if (response.status === 401 && path !== "/v1/auth/login") {
        clearSession();
        renderAuthUI();
      }
      const err = new Error(extractErrorMessage(body, response.status));
      err.status = response.status;
      err.payload = body;
      throw err;
    }
    return body;
  }

  function loadSession() {
    try {
      const raw = localStorage.getItem(STORAGE_KEY);
      if (!raw) return;
      const parsed = JSON.parse(raw);
      if (parsed && parsed.token && parsed.operator) {
        state.token = parsed.token;
        state.operator = parsed.operator;
      }
    } catch (_err) {
      localStorage.removeItem(STORAGE_KEY);
    }
  }

  function saveSession(token, operator) {
    state.token = token;
    state.operator = operator;
    localStorage.setItem(STORAGE_KEY, JSON.stringify({ token, operator }));
  }

  function clearSession() {
    state.token = null;
    state.operator = null;
    localStorage.removeItem(STORAGE_KEY);
    stopPolling();
  }

  function renderAuthUI() {
    const loggedIn = Boolean(state.token && state.operator);
    el("login-card").classList.toggle("hidden", loggedIn);
    el("operator-workspace").classList.toggle("hidden", !loggedIn);
    el("operator-session-bar").classList.toggle("hidden", !loggedIn);

    if (loggedIn) {
      el("operator-name").textContent = state.operator.name;
      el("operator-meta").textContent = `${state.operator.operator_id} | ${state.operator.username}`;
    }
  }

  function switchTab(tabName) {
    state.activeTab = tabName;
    document.querySelectorAll(".tab-btn").forEach((btn) => {
      const active = btn.dataset.tab === tabName;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", active ? "true" : "false");
      btn.setAttribute("tabindex", active ? "0" : "-1");
    });
    document.querySelectorAll(".tab-panel").forEach((panel) => {
      const active = panel.id === `tab-${tabName}`;
      panel.classList.toggle("active", active);
      panel.hidden = !active;
    });
  }

  async function checkApiHealth() {
    const pill = el("api-status-pill");
    try {
      const data = await apiFetch("/health");
      state.health = data;
      if (data.status === "healthy") {
        pill.className = "status-chip status-ok";
        pill.textContent = "API B: Sehat";
      } else {
        pill.className = "status-chip status-warn";
        pill.textContent = "API B: Broker Menunggu";
      }
      renderWorkerStatus();
    } catch (_err) {
      pill.className = "status-chip status-down";
      pill.textContent = "API B: Offline";
    }
  }

  function renderWorkerStatus() {
    const rw = state.health?.rabbitmq_worker;
    const badge = el("worker-status-badge");
    const text = el("worker-stats-text");
    const pauseBtn = el("pause-worker-btn");
    const resumeBtn = el("resume-worker-btn");

    if (!rw) {
      badge.className = "badge badge-UNKNOWN";
      badge.textContent = "TIDAK DIKETAHUI";
      return;
    }

    const statusLabel = rw.paused ? "PAUSED" : rw.status || "UNKNOWN";
    badge.className = `badge badge-${escapeHtml(statusLabel)}`;
    badge.textContent = statusLabel;
    text.textContent = `Diproses: ${rw.processed_count} | Duplikat diabaikan: ${rw.duplicate_count} | Gagal (DLQ): ${rw.failed_count}`;
    pauseBtn.disabled = Boolean(rw.paused);
    resumeBtn.disabled = !Boolean(rw.paused);
  }

  async function loadAssets() {
    const errBox = el("assets-error");
    const loadingBox = el("assets-loading");
    const emptyBox = el("assets-empty");
    const tableWrap = el("assets-table-wrap");

    showAlert(errBox, "");
    loadingBox.classList.remove("hidden");

    const search = el("assets-search").value.trim();
    const qs = new URLSearchParams({ limit: "100", offset: "0" });
    if (search) qs.set("search", search);

    try {
      const data = await apiFetch(`/v1/assets?${qs.toString()}`);
      state.assets = Array.isArray(data.items) ? data.items : [];
      loadingBox.classList.add("hidden");
      renderAssetsTable(emptyBox, tableWrap);
    } catch (err) {
      loadingBox.classList.add("hidden");
      tableWrap.classList.add("hidden");
      emptyBox.classList.add("hidden");
      showAlert(errBox, escapeHtml(err.message), "error");
    }
  }

  function renderAssetsTable(emptyBox, tableWrap) {
    const tbody = el("assets-table-body");
    if (!state.assets.length) {
      tableWrap.classList.add("hidden");
      emptyBox.classList.remove("hidden");
      return;
    }

    emptyBox.classList.add("hidden");
    tableWrap.classList.remove("hidden");

    tbody.innerHTML = state.assets
      .map(
        (asset) => `
          <tr>
            <td class="mono">${escapeHtml(asset.code)}</td>
            <td>
              <strong>${escapeHtml(asset.name)}</strong>
              <div class="muted small mono">${escapeHtml(asset.asset_id)}</div>
            </td>
            <td>${escapeHtml(asset.category)}</td>
            <td>${escapeHtml(asset.location)}</td>
            <td><span class="badge badge-${escapeHtml(asset.condition)}">${escapeHtml(asset.condition)}</span></td>
            <td><strong>${asset.available_stock}</strong> / ${asset.total_stock} ${escapeHtml(asset.unit)}</td>
          </tr>
        `
      )
      .join("");
  }

  async function loadOperatorLoans({ silent = false } = {}) {
    if (!state.token) return;
    const errBox = el("queue-error");
    const loadingBox = el("queue-loading");
    const emptyBox = el("queue-empty");
    const tableWrap = el("queue-table-wrap");

    showAlert(errBox, "");
    if (!silent && !state.loans.length) {
      loadingBox.classList.remove("hidden");
    }

    const statusFilter = el("loans-status-filter").value;
    const qs = new URLSearchParams({ limit: "100", offset: "0" });
    if (statusFilter) qs.set("status", statusFilter);

    try {
      const data = await apiFetch(`/v1/operator/loans?${qs.toString()}`);
      state.loans = Array.isArray(data.items) ? data.items : [];
      state.summary = data.summary || null;
      el("queue-count-badge").textContent = String(data.total ?? state.loans.length);
      el("queue-polling-meta").textContent =
        `Auto-polling aktif setiap 3 detik | Sinkron terakhir: ${new Date().toLocaleTimeString("id-ID")}`;

      loadingBox.classList.add("hidden");
      renderSummaryKPIs();
      renderQueueTable(emptyBox, tableWrap);
      renderActionDetail();
    } catch (err) {
      loadingBox.classList.add("hidden");
      showAlert(errBox, escapeHtml(err.message), "error");
    }
  }

  function renderSummaryKPIs() {
    const s = state.summary;
    if (!s) return;
    el("kpi-asset-types").textContent = String(s.total_asset_types ?? "-");
    el("kpi-available-units").textContent = `${s.total_available_units ?? 0}/${s.total_stock_units ?? 0}`;
    el("kpi-pending-loans").textContent = String(s.loans_by_status?.PENDING_APPROVAL ?? 0);
    el("kpi-outbox-pending").textContent = String(s.pending_outbox_events ?? 0);
  }

  function renderQueueTable(emptyBox, tableWrap) {
    const tbody = el("queue-table-body");
    if (!state.loans.length) {
      tableWrap.classList.add("hidden");
      emptyBox.classList.remove("hidden");
      return;
    }

    emptyBox.classList.add("hidden");
    tableWrap.classList.remove("hidden");

    tbody.innerHTML = state.loans
      .map((loan) => {
        const isSelected = loan.transaction_id === state.selectedTransactionId;
        const canApprove = loan.status === "PENDING_APPROVAL";
        const canHandover = loan.status === "APPROVED";
        const canReject = loan.status === "PENDING_APPROVAL" || loan.status === "APPROVED";

        return `
          <tr class="${isSelected ? "selected-row" : ""}" data-tx-id="${escapeHtml(loan.transaction_id)}">
            <td class="mono">
              <strong>${escapeHtml(loan.transaction_id)}</strong>
              <div class="muted small">v${loan.aggregate_version} | ${escapeHtml(formatDateTime(loan.updated_at))}</div>
            </td>
            <td class="mono">${escapeHtml(loan.correlation_id)}</td>
            <td>
              <strong>${escapeHtml(loan.borrower_name)}</strong>
              <div class="muted small mono">${escapeHtml(loan.borrower_nim)}</div>
            </td>
            <td>
              <strong>${escapeHtml(loan.asset_name)}</strong>
              <div class="muted small">${loan.quantity} ${escapeHtml(loan.unit)} (${escapeHtml(loan.asset_id)})</div>
            </td>
            <td><span class="badge badge-${escapeHtml(loan.status)}">${escapeHtml(loan.status)}</span></td>
            <td>
              <div class="inline-actions">
                ${
                  canApprove
                    ? `<button type="button" class="btn btn-primary btn-sm quick-action-btn" data-action="approve" data-tx="${escapeHtml(loan.transaction_id)}">Approve</button>`
                    : ""
                }
                ${
                  canHandover
                    ? `<button type="button" class="btn btn-info btn-sm quick-action-btn" data-action="handover" data-tx="${escapeHtml(loan.transaction_id)}">Handover</button>`
                    : ""
                }
                ${
                  canReject
                    ? `<button type="button" class="btn btn-danger btn-sm quick-action-btn" data-action="reject" data-tx="${escapeHtml(loan.transaction_id)}">Reject</button>`
                    : ""
                }
                <button type="button" class="btn btn-outline btn-sm select-row-btn" data-tx="${escapeHtml(loan.transaction_id)}">Detail</button>
              </div>
            </td>
          </tr>
        `;
      })
      .join("");

    tbody.querySelectorAll("tr[data-tx-id]").forEach((row) => {
      row.addEventListener("click", (e) => {
        if (e.target.closest("button")) return;
        state.selectedTransactionId = row.dataset.txId;
        renderQueueTable(emptyBox, tableWrap);
        renderActionDetail();
      });
    });

    tbody.querySelectorAll(".select-row-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.selectedTransactionId = btn.dataset.tx;
        renderQueueTable(emptyBox, tableWrap);
        renderActionDetail();
      });
    });

    tbody.querySelectorAll(".quick-action-btn").forEach((btn) => {
      btn.addEventListener("click", async () => {
        state.selectedTransactionId = btn.dataset.tx;
        renderQueueTable(emptyBox, tableWrap);
        renderActionDetail();
        await executeLoanAction(btn.dataset.tx, btn.dataset.action);
      });
    });
  }

  function renderActionDetail() {
    const emptyBox = el("action-detail-empty");
    const panel = el("action-detail-panel");
    const loan = state.loans.find((l) => l.transaction_id === state.selectedTransactionId);

    if (!loan) {
      emptyBox.classList.remove("hidden");
      panel.classList.add("hidden");
      return;
    }

    emptyBox.classList.add("hidden");
    panel.classList.remove("hidden");

    el("action-detail-meta").innerHTML = `
      <div class="kv-row"><dt>Transaction ID</dt><dd class="mono">${escapeHtml(loan.transaction_id)}</dd></div>
      <div class="kv-row"><dt>Correlation ID</dt><dd class="mono">${escapeHtml(loan.correlation_id)}</dd></div>
      <div class="kv-row"><dt>Status</dt><dd><span class="badge badge-${escapeHtml(loan.status)}">${escapeHtml(loan.status)}</span> (v${loan.aggregate_version})</dd></div>
      <div class="kv-row"><dt>Peminjam</dt><dd>${escapeHtml(loan.borrower_name)} (${escapeHtml(loan.borrower_nim)})</dd></div>
      <div class="kv-row"><dt>Alat &amp; Jumlah</dt><dd>${escapeHtml(loan.asset_name)} (${loan.quantity} ${escapeHtml(loan.unit)})</dd></div>
      <div class="kv-row"><dt>Keperluan</dt><dd>${escapeHtml(loan.loan_purpose || "-")}</dd></div>
      <div class="kv-row"><dt>Batas Kembali</dt><dd>${escapeHtml(formatDateTime(loan.due_at))}</dd></div>
      <div class="kv-row"><dt>Catatan</dt><dd>${escapeHtml(loan.notes || "-")}</dd></div>
    `;

    el("detail-approve-btn").disabled = loan.status !== "PENDING_APPROVAL";
    el("detail-handover-btn").disabled = loan.status !== "APPROVED";
    el("detail-reject-btn").disabled =
      loan.status !== "PENDING_APPROVAL" && loan.status !== "APPROVED";
  }

  async function executeLoanAction(transactionId, action) {
    const globalBanner = el("global-action-banner");
    const detailErr = el("detail-action-error");
    showAlert(globalBanner, "");
    showAlert(detailErr, "");

    const noteText = el("operator-action-notes").value.trim();
    const verified = el("handover-verified-checkbox").checked;
    const loan = state.loans.find((l) => l.transaction_id === transactionId);
    const idempKey = `${action}-${transactionId}-v${(loan?.aggregate_version || 0) + 1}`;

    let path = "";
    let body = {};

    if (action === "approve") {
      path = `/v1/operator/loans/${encodeURIComponent(transactionId)}/approve`;
      body = {
        operator_id: state.operator.operator_id,
        operator_name: state.operator.name,
        decision: "APPROVED",
        handover_immediately: false,
        notes: noteText || "Disetujui oleh operator lab.",
      };
    } else if (action === "handover") {
      path = `/v1/operator/loans/${encodeURIComponent(transactionId)}/handover`;
      body = {
        operator_id: state.operator.operator_id,
        operator_name: state.operator.name,
        condition_at_handover: "GOOD",
        borrower_identity_verified: verified,
        notes: noteText || "Alat telah diserahkan kepada peminjam.",
      };
    } else if (action === "reject") {
      path = `/v1/operator/loans/${encodeURIComponent(transactionId)}/reject`;
      body = {
        operator_id: state.operator.operator_id,
        operator_name: state.operator.name,
        reason: noteText || "Ditolak oleh operator lab.",
        notes: noteText || "Ditolak oleh operator lab.",
      };
    } else {
      return;
    }

    try {
      const res = await apiFetch(path, {
        method: "POST",
        headers: { "Idempotency-Key": idempKey },
        body: JSON.stringify(body),
      });
      el("operator-action-notes").value = "";
      showAlert(
        globalBanner,
        `Aksi <strong>${escapeHtml(action.toUpperCase())}</strong> berhasil untuk <code class="mono">${escapeHtml(res.transaction_id)}</code>: status <strong>${escapeHtml(res.status)}</strong> (v${res.aggregate_version}, sisa stok: ${res.available_stock_remaining}).`,
        "success"
      );
      await Promise.all([loadOperatorLoans({ silent: true }), loadAssets(), checkApiHealth()]);
    } catch (err) {
      showAlert(detailErr, escapeHtml(err.message), "error");
      showAlert(globalBanner, escapeHtml(err.message), "error");
    }
  }

  async function toggleWorker(action) {
    const feedback = el("worker-feedback");
    showAlert(feedback, "");
    try {
      const res = await apiFetch(`/v1/operator/worker/${action}`, {
        method: "POST",
      });
      showAlert(feedback, escapeHtml(res.message), res.paused ? "warn" : "success");
      await Promise.all([checkApiHealth(), loadOperatorLoans({ silent: true })]);
    } catch (err) {
      showAlert(feedback, escapeHtml(err.message), "error");
    }
  }

  function startPolling() {
    stopPolling();
    if (!state.token) return;
    state.pollTimer = setInterval(() => {
      if (state.token) {
        loadOperatorLoans({ silent: true });
        checkApiHealth();
      }
    }, POLL_INTERVAL_MS);
  }

  function stopPolling() {
    if (state.pollTimer !== null) {
      clearInterval(state.pollTimer);
      state.pollTimer = null;
    }
  }

  function initEvents() {
    const tabButtons = Array.from(document.querySelectorAll(".tab-btn"));
    tabButtons.forEach((btn, idx) => {
      btn.addEventListener("click", () => switchTab(btn.dataset.tab));
      btn.addEventListener("keydown", (e) => {
        if (e.key === "ArrowRight") {
          e.preventDefault();
          const next = tabButtons[(idx + 1) % tabButtons.length];
          next.focus();
          switchTab(next.dataset.tab);
        } else if (e.key === "ArrowLeft") {
          e.preventDefault();
          const prev = tabButtons[(idx - 1 + tabButtons.length) % tabButtons.length];
          prev.focus();
          switchTab(prev.dataset.tab);
        }
      });
    });

    el("fill-demo-btn").addEventListener("click", () => {
      el("login-username").value = "operator_lab";
      el("login-password").value = "operator123";
    });

    el("login-form").addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = el("login-error");
      showAlert(errBox, "");
      try {
        const res = await apiFetch("/v1/auth/login", {
          method: "POST",
          body: JSON.stringify({
            username: el("login-username").value.trim(),
            password: el("login-password").value,
          }),
        });
        saveSession(res.access_token, res.operator);
        renderAuthUI();
        el("login-password").value = "";
        await refreshAuthenticatedData();
        startPolling();
      } catch (err) {
        showAlert(errBox, escapeHtml(err.message), "error");
      }
    });

    el("logout-btn").addEventListener("click", () => {
      clearSession();
      renderAuthUI();
    });

    el("pause-worker-btn").addEventListener("click", () => toggleWorker("pause"));
    el("resume-worker-btn").addEventListener("click", () => toggleWorker("resume"));
    el("refresh-overview-btn").addEventListener("click", refreshAuthenticatedData);
    el("assets-search").addEventListener("input", () => {
      clearTimeout(window.__assetTimer);
      window.__assetTimer = setTimeout(loadAssets, 250);
    });

    el("refresh-queue-btn").addEventListener("click", () => loadOperatorLoans());
    el("loans-status-filter").addEventListener("change", () => loadOperatorLoans());

    el("detail-approve-btn").addEventListener("click", () => {
      if (state.selectedTransactionId) executeLoanAction(state.selectedTransactionId, "approve");
    });
    el("detail-handover-btn").addEventListener("click", () => {
      if (state.selectedTransactionId) executeLoanAction(state.selectedTransactionId, "handover");
    });
    el("detail-reject-btn").addEventListener("click", () => {
      if (state.selectedTransactionId) executeLoanAction(state.selectedTransactionId, "reject");
    });
  }

  async function refreshAuthenticatedData() {
    await Promise.all([checkApiHealth(), loadAssets(), loadOperatorLoans()]);
  }

  async function boot() {
    loadSession();
    renderAuthUI();
    initEvents();
    await checkApiHealth();
    if (state.token) {
      await refreshAuthenticatedData();
      startPolling();
    }
  }

  boot();
})();
