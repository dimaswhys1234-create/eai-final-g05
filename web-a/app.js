(() => {
  const API_BASE = "http://localhost:8001";
  const STORAGE_KEY = "eai_g05_app_a_session";
  const POLL_INTERVAL_MS = 3000;

  const state = {
    token: null,
    student: null,
    assets: [],
    loans: [],
    selectedTransactionId: "",
    activeTab: "catalog",
    detailTimer: null,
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
        `Tidak dapat terhubung ke backend Aplikasi A (${API_BASE}). Pastikan container app-a berjalan.`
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
      if (parsed && parsed.token && parsed.student) {
        state.token = parsed.token;
        state.student = parsed.student;
      }
    } catch (_err) {
      localStorage.removeItem(STORAGE_KEY);
    }
  }

  function saveSession(token, student) {
    state.token = token;
    state.student = student;
    localStorage.setItem(STORAGE_KEY, JSON.stringify({ token, student }));
  }

  function clearSession() {
    state.token = null;
    state.student = null;
    localStorage.removeItem(STORAGE_KEY);
  }

  function renderAuthUI() {
    const loggedIn = Boolean(state.token && state.student);
    el("login-card").classList.toggle("hidden", loggedIn);
    el("user-session-bar").classList.toggle("hidden", !loggedIn);
    el("loan-auth-warning").classList.toggle("hidden", loggedIn);
    el("loan-submit-btn").disabled = !loggedIn;

    if (loggedIn) {
      el("session-name").textContent = state.student.name;
      el("session-nim").textContent = `${state.student.nim} | ${state.student.username}`;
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

    if (tabName === "requests") {
      loadLoans();
    } else if (tabName === "detail") {
      loadLoans({ keepDetail: true }).then(() => loadLoanDetail());
      startDetailPolling();
      return;
    }
    stopDetailPolling();
  }

  async function checkApiHealth() {
    const pill = el("api-status-pill");
    try {
      const data = await apiFetch("/health");
      if (data.status === "healthy") {
        pill.className = "status-chip status-ok";
        pill.textContent = "API A: Sehat";
      } else {
        pill.className = "status-chip status-warn";
        pill.textContent = "API A: Broker Menunggu";
      }
    } catch (_err) {
      pill.className = "status-chip status-down";
      pill.textContent = "API A: Offline";
    }
  }

  async function loadCatalog() {
    const errorBox = el("catalog-error");
    const loadingBox = el("catalog-loading");
    const emptyBox = el("catalog-empty");
    const tableWrap = el("catalog-table-wrap");

    showAlert(errorBox, "");
    loadingBox.classList.remove("hidden");
    emptyBox.classList.add("hidden");
    tableWrap.classList.add("hidden");

    const search = el("catalog-search").value.trim();
    const qs = new URLSearchParams({ limit: "50", offset: "0" });
    if (search) qs.set("search", search);

    try {
      const data = await apiFetch(`/v1/catalog?${qs.toString()}`);
      state.assets = Array.isArray(data.items) ? data.items : [];
      loadingBox.classList.add("hidden");
      renderCatalog();
      populateAssetSelect();
    } catch (err) {
      state.assets = [];
      loadingBox.classList.add("hidden");
      renderCatalog();
      showAlert(errorBox, escapeHtml(err.message), "error");
    }
  }

  function renderCatalog() {
    const emptyBox = el("catalog-empty");
    const tableWrap = el("catalog-table-wrap");
    const tbody = el("catalog-table-body");
    const selectedId = el("loan-asset-select").value;

    if (!state.assets.length) {
      tableWrap.classList.add("hidden");
      if (el("catalog-error").classList.contains("hidden")) {
        emptyBox.classList.remove("hidden");
      }
      return;
    }

    emptyBox.classList.add("hidden");
    tableWrap.classList.remove("hidden");

    tbody.innerHTML = state.assets
      .map((item) => {
        const stock = Number(item.available_stock ?? 0);
        const total = Number(item.total_stock ?? 0);
        const stockClass =
          stock === 0 ? "badge-stock-empty" : stock <= 2 ? "badge-stock-low" : "badge-stock-ok";
        const selectedClass = item.asset_id === selectedId ? "selected-row" : "";
        return `
          <tr class="${selectedClass}">
            <td class="mono">${escapeHtml(item.code)}</td>
            <td>
              <strong>${escapeHtml(item.name)}</strong>
              <div class="muted small">${escapeHtml(item.category || "-")} (${escapeHtml(item.asset_id)})</div>
            </td>
            <td>${escapeHtml(item.location)}</td>
            <td><span class="badge badge-${escapeHtml(item.condition)}">${escapeHtml(item.condition)}</span></td>
            <td><span class="badge ${stockClass}">${stock}/${total} ${escapeHtml(item.unit || "unit")}</span></td>
            <td>
              <button type="button" class="btn btn-outline btn-sm select-asset-btn"
                data-asset-id="${escapeHtml(item.asset_id)}">
                Pilih
              </button>
            </td>
          </tr>
        `;
      })
      .join("");

    tbody.querySelectorAll(".select-asset-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        el("loan-asset-select").value = btn.dataset.assetId;
        updateSelectedAssetPreview();
        renderCatalog();
      });
    });
  }

  function populateAssetSelect() {
    const select = el("loan-asset-select");
    const prev = select.value;
    const options = [`<option value="">Pilih alat dari katalog</option>`];
    state.assets.forEach((item) => {
      options.push(
        `<option value="${escapeHtml(item.asset_id)}">${escapeHtml(item.code)} : ${escapeHtml(item.name)} (stok ${item.available_stock})</option>`
      );
    });
    select.innerHTML = options.join("");
    if (prev && state.assets.some((a) => a.asset_id === prev)) {
      select.value = prev;
    }
    updateSelectedAssetPreview();
  }

  function updateSelectedAssetPreview() {
    const preview = el("selected-asset-preview");
    const assetId = el("loan-asset-select").value;
    const item = state.assets.find((a) => a.asset_id === assetId);
    if (!item) {
      preview.classList.add("hidden");
      preview.innerHTML = "";
      return;
    }
    preview.classList.remove("hidden");
    preview.innerHTML = `
      <strong>${escapeHtml(item.name)}</strong> (<span class="mono">${escapeHtml(item.asset_id)}</span>)<br />
      Lokasi rak: ${escapeHtml(item.location)} | Sisa stok: <strong>${item.available_stock} ${escapeHtml(item.unit)}</strong>
    `;
  }

  async function submitLoan(event) {
    event.preventDefault();
    const errBox = el("loan-submit-error");
    const okBox = el("loan-submit-success");
    showAlert(errBox, "");
    showAlert(okBox, "");

    if (!state.token) {
      showAlert(errBox, "Login sebagai mahasiswa diperlukan sebelum mengajukan pinjaman.", "error");
      return;
    }

    const assetId = el("loan-asset-select").value;
    if (!assetId) {
      showAlert(errBox, "Silakan pilih alat lab terlebih dahulu.", "error");
      return;
    }

    const selectedAsset = state.assets.find((a) => a.asset_id === assetId);
    const quantity = Number(el("loan-quantity").value || 1);
    const dueRaw = el("loan-due-at").value;
    const dueAt = dueRaw ? `${dueRaw}:00+07:00` : null;

    const payload = {
      asset_id: assetId,
      asset_code: selectedAsset ? selectedAsset.code : null,
      asset_name: selectedAsset ? selectedAsset.name : assetId,
      quantity,
      unit: selectedAsset ? selectedAsset.unit : "unit",
      loan_purpose: el("loan-purpose").value.trim(),
      lab_location: selectedAsset ? selectedAsset.location : null,
      due_at: dueAt,
      notes: el("loan-notes").value.trim() || null,
    };

    const submitBtn = el("loan-submit-btn");
    submitBtn.disabled = true;
    submitBtn.textContent = "Memeriksa stok gRPC...";

    try {
      const res = await apiFetch("/v1/loans", {
        method: "POST",
        body: JSON.stringify(payload),
      });
      state.selectedTransactionId = res.transaction_id;
      showAlert(
        okBox,
        `Pengajuan diterima (HTTP 202).<br/>
        Transaction ID: <code class="mono">${escapeHtml(res.transaction_id)}</code><br/>
        Correlation ID: <code class="mono">${escapeHtml(res.correlation_id)}</code><br/>
        <button type="button" id="jump-detail-btn" class="btn btn-text">Buka Detail &amp; Timeline Pelacakan</button>`,
        "success"
      );
      el("jump-detail-btn").addEventListener("click", () => switchTab("detail"));
      el("loan-purpose").value = "";
      el("loan-notes").value = "";
      await loadLoans({ keepDetail: true });
    } catch (err) {
      showAlert(errBox, escapeHtml(err.message), "error");
    } finally {
      submitBtn.disabled = !Boolean(state.token);
      submitBtn.textContent = "Ajukan Peminjaman";
    }
  }

  async function loadLoans({ keepDetail = false } = {}) {
    const errBox = el("loans-error");
    const loadingBox = el("loans-loading");
    const emptyBox = el("loans-empty");
    const tableWrap = el("loans-table-wrap");

    showAlert(errBox, "");
    loadingBox.classList.remove("hidden");

    const statusFilter = el("requests-status-filter").value;
    const qs = new URLSearchParams({ limit: "100", offset: "0" });
    if (statusFilter) qs.set("status", statusFilter);

    try {
      const data = await apiFetch(`/v1/loans?${qs.toString()}`);
      state.loans = Array.isArray(data.items) ? data.items : [];
      el("requests-count-badge").textContent = String(data.total ?? state.loans.length);
      loadingBox.classList.add("hidden");
      renderLoansTable(emptyBox, tableWrap);
      populateDetailSelect(keepDetail);
    } catch (err) {
      loadingBox.classList.add("hidden");
      tableWrap.classList.add("hidden");
      emptyBox.classList.add("hidden");
      showAlert(errBox, escapeHtml(err.message), "error");
    }
  }

  function renderLoansTable(emptyBox, tableWrap) {
    const tbody = el("loans-table-body");
    if (!state.loans.length) {
      tableWrap.classList.add("hidden");
      emptyBox.classList.remove("hidden");
      return;
    }

    emptyBox.classList.add("hidden");
    tableWrap.classList.remove("hidden");

    tbody.innerHTML = state.loans
      .map(
        (loan) => `
          <tr>
            <td class="mono">${escapeHtml(loan.transaction_id)}</td>
            <td class="mono">${escapeHtml(loan.correlation_id)}</td>
            <td>
              <strong>${escapeHtml(loan.asset_name)}</strong>
              <div class="muted small mono">${escapeHtml(loan.asset_id)}</div>
            </td>
            <td>${loan.quantity} ${escapeHtml(loan.unit)}</td>
            <td>${escapeHtml(loan.loan_purpose)}</td>
            <td><span class="badge badge-${escapeHtml(loan.status)}">${escapeHtml(loan.status)}</span></td>
            <td class="mono">v${loan.last_aggregate_version}</td>
            <td>${escapeHtml(formatDateTime(loan.updated_at))}</td>
            <td>
              <button type="button" class="btn btn-outline btn-sm view-detail-btn" data-tx-id="${escapeHtml(loan.transaction_id)}">
                Timeline
              </button>
            </td>
          </tr>
        `
      )
      .join("");

    tbody.querySelectorAll(".view-detail-btn").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.selectedTransactionId = btn.dataset.txId;
        switchTab("detail");
      });
    });
  }

  function populateDetailSelect(keepDetail) {
    const select = el("detail-tx-select");
    const options = [`<option value="">Pilih Transaction ID</option>`];
    state.loans.forEach((loan) => {
      options.push(
        `<option value="${escapeHtml(loan.transaction_id)}">${escapeHtml(loan.transaction_id)} (${escapeHtml(loan.status)})</option>`
      );
    });
    select.innerHTML = options.join("");

    if (!state.selectedTransactionId && state.loans.length && !keepDetail) {
      state.selectedTransactionId = state.loans[0].transaction_id;
    }
    if (state.selectedTransactionId) {
      select.value = state.selectedTransactionId;
    }
  }

  async function loadLoanDetail() {
    const errBox = el("detail-error");
    const emptyBox = el("detail-empty");
    const contentBox = el("detail-content");
    showAlert(errBox, "");

    const txId = el("detail-tx-select").value || state.selectedTransactionId;
    if (!txId) {
      emptyBox.classList.remove("hidden");
      contentBox.classList.add("hidden");
      return;
    }

    state.selectedTransactionId = txId;
    try {
      const detail = await apiFetch(`/v1/loans/${encodeURIComponent(txId)}`);
      emptyBox.classList.add("hidden");
      contentBox.classList.remove("hidden");
      renderLoanDetail(detail);
      el("polling-meta-text").textContent =
        `Auto-polling aktif setiap 3 detik | Sinkron terakhir: ${new Date().toLocaleTimeString("id-ID")}`;
    } catch (err) {
      showAlert(errBox, escapeHtml(err.message), "error");
    }
  }

  function renderLoanDetail(detail) {
    el("detail-meta-list").innerHTML = `
      <div class="meta-pair"><dt>Transaction ID</dt><dd class="mono">${escapeHtml(detail.transaction_id)}</dd></div>
      <div class="meta-pair"><dt>Correlation ID</dt><dd class="mono">${escapeHtml(detail.correlation_id)}</dd></div>
      <div class="meta-pair"><dt>Status Terkini</dt><dd><span class="badge badge-${escapeHtml(detail.status)}">${escapeHtml(detail.status)}</span> <span class="mono">(v${detail.last_aggregate_version})</span></dd></div>
      <div class="meta-pair"><dt>Alat &amp; Jumlah</dt><dd>${escapeHtml(detail.asset_name)} (${detail.quantity} ${escapeHtml(detail.unit)})</dd></div>
      <div class="meta-pair"><dt>Peminjam</dt><dd>${escapeHtml(detail.borrower_name)} (${escapeHtml(detail.borrower_nim)})</dd></div>
      <div class="meta-pair"><dt>Keperluan</dt><dd>${escapeHtml(detail.loan_purpose)}</dd></div>
    `;

    const list = el("detail-timeline-list");
    const timeline = Array.isArray(detail.timeline) ? detail.timeline : [];
    if (!timeline.length) {
      list.innerHTML = `<li class="muted">Belum ada riwayat perubahan status.</li>`;
      return;
    }

    list.innerHTML = timeline
      .map(
        (ev) => `
          <li class="timeline-item">
            <div class="timeline-head">
              <div>
                <span class="badge badge-${escapeHtml(ev.status)}">${escapeHtml(ev.status)}</span>
                <strong class="mono small"> v${ev.aggregate_version}</strong>
              </div>
              <span class="timeline-meta">${escapeHtml(formatDateTime(ev.occurred_at))}</span>
            </div>
            <p class="timeline-note">${escapeHtml(ev.note || "-")}</p>
            <div class="timeline-meta">
              Aktor: ${escapeHtml(ev.actor_name || "-")}
              ${ev.event_id ? ` | Event ID: <code class="mono">${escapeHtml(ev.event_id)}</code>` : " | Pencatatan lokal Aplikasi A"}
            </div>
          </li>
        `
      )
      .join("");
  }

  function startDetailPolling() {
    stopDetailPolling();
    state.detailTimer = setInterval(() => {
      if (state.activeTab === "detail") {
        loadLoanDetail();
      }
    }, POLL_INTERVAL_MS);
  }

  function stopDetailPolling() {
    if (state.detailTimer !== null) {
      clearInterval(state.detailTimer);
      state.detailTimer = null;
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
      el("login-username").value = "mahasiswa1";
      el("login-password").value = "mhs123";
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
        saveSession(res.access_token, res.student);
        renderAuthUI();
        el("login-password").value = "";
      } catch (err) {
        showAlert(errBox, escapeHtml(err.message), "error");
      }
    });

    el("logout-btn").addEventListener("click", () => {
      clearSession();
      renderAuthUI();
    });

    el("refresh-catalog-btn").addEventListener("click", loadCatalog);
    el("catalog-search").addEventListener("input", () => {
      clearTimeout(window.__catTimer);
      window.__catTimer = setTimeout(loadCatalog, 250);
    });
    el("loan-asset-select").addEventListener("change", () => {
      updateSelectedAssetPreview();
      renderCatalog();
    });
    el("loan-form").addEventListener("submit", submitLoan);

    el("refresh-loans-btn").addEventListener("click", () => loadLoans({ keepDetail: true }));
    el("requests-status-filter").addEventListener("change", () => loadLoans({ keepDetail: true }));

    el("detail-tx-select").addEventListener("change", (e) => {
      state.selectedTransactionId = e.target.value;
      loadLoanDetail();
    });
    el("refresh-detail-btn").addEventListener("click", loadLoanDetail);
  }

  async function boot() {
    loadSession();
    renderAuthUI();
    initEvents();
    await Promise.all([checkApiHealth(), loadCatalog(), loadLoans()]);
    setInterval(checkApiHealth, 10000);
  }

  boot();
})();
