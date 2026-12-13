/** Table filters and dashboard interaction wiring. */

export function wireTableFilters(root) {
  if (!root) return;
  root.querySelectorAll(".search-box").forEach((box) => {
    if (box.dataset.wired === "true") {
      box.querySelector("input[data-filter-table]")?.dispatchEvent(new Event("input"));
      return;
    }
    box.dataset.wired = "true";
    const input = box.querySelector("input[data-filter-table]");
    const clearBtn = box.querySelector(".search-clear");
    if (!input) return;
    const statusFilter = root.querySelector("[data-market-status]");
    if (statusFilter && root.dataset.marketStatus) {
      statusFilter.value = root.dataset.marketStatus;
    }
    const update = () => {
      const query = input.value.trim().toLowerCase();
      const status = statusFilter?.value || "all";
      box.dataset.hasValue = query ? "true" : "false";
      if (clearBtn) clearBtn.hidden = !query;
      const targetSelector = input.dataset.filterTable;
      const container = targetSelector
        ? box.closest(targetSelector) || root.querySelector(targetSelector)
        : box.closest(".block, .card");
      if (!container) return;
      const tbody = container.querySelector("tbody");
      if (!tbody) return;
      const rows = tbody.querySelectorAll("tr:not(.search-empty-row)");
      let visibleCount = 0;
      rows.forEach((row) => {
        const text = row.textContent.toLowerCase();
        const rowStatus = row.querySelector("[data-membership-status]")?.dataset.membershipStatus;
        const match = (query.length === 0 || text.includes(query))
          && (status === "all" || rowStatus === status);
        row.hidden = !match;
        if (match) visibleCount++;
      });
      let emptyRow = tbody.querySelector(".search-empty-row");
      if ((query.length > 0 || status !== "all") && visibleCount === 0 && rows.length > 0) {
        if (!emptyRow) {
          emptyRow = document.createElement("tr");
          emptyRow.className = "search-empty-row";
          const colCount = container.querySelectorAll("thead th").length || 1;
          const cell = document.createElement("td");
          cell.colSpan = colCount;
          cell.className = "search-empty-cell";
          const small = document.createElement("small");
          small.className = "muted";
          small.textContent = "没有匹配结果";
          cell.appendChild(small);
          emptyRow.appendChild(cell);
          tbody.appendChild(emptyRow);
        } else {
          emptyRow.hidden = false;
        }
      } else if (emptyRow) {
        emptyRow.hidden = true;
      }
    };
    input.addEventListener("input", update);
    statusFilter?.addEventListener("change", () => {
      root.dataset.marketStatus = statusFilter.value;
      update();
    });
    input.addEventListener("keydown", (e) => {
      if (e.key === "Escape") {
        input.value = "";
        update();
        input.blur();
      }
    });
    clearBtn?.addEventListener("click", () => {
      input.value = "";
      update();
      input.focus();
    });
    update();
  });
}

let copyToastTimer = null;

function showCopyToast(message) {
  if (typeof document === "undefined" || !document.body) return;
  let toast = document.getElementById("copy-toast");
  if (!toast) {
    toast = document.createElement("div");
    toast.id = "copy-toast";
    toast.className = "copy-toast";
    toast.setAttribute("role", "status");
    toast.setAttribute("aria-live", "polite");
    document.body.appendChild(toast);
  }
  toast.textContent = message;
  toast.hidden = false;
  clearTimeout(copyToastTimer);
  copyToastTimer = setTimeout(() => {
    toast.hidden = true;
  }, 1500);
}

export function wireClickToCopy(root) {
  if (!root) return;
  const elements = root.querySelectorAll("td.cut, td.sym, code.notranslate, [data-copy-target]");
  elements.forEach((el) => {
    if (el.dataset.copyWired === "true") return;
    el.dataset.copyWired = "true";
    el.style.cursor = "pointer";
    if (!el.title) el.title = "点击复制到剪贴板";
    el.addEventListener("click", async (e) => {
      e.stopPropagation();
      const textToCopy = el.dataset.copyValue || el.textContent.trim();
      if (!textToCopy || textToCopy === "—") return;
      try {
        await navigator.clipboard.writeText(textToCopy);
        const originalTitle = el.title;
        el.title = "已复制 ✓";
        el.classList.add("copied-pulse");
        showCopyToast(`已复制 ${textToCopy}`);
        setTimeout(() => {
          el.title = originalTitle;
          el.classList.remove("copied-pulse");
        }, 1500);
      } catch {
        // clipboard fallback ignored
      }
    });
  });
}

export function wireTableSorting(root) {
  if (!root) return;
  const tables = root.querySelectorAll(".data-table");
  tables.forEach((table) => {
    const headers = table.querySelectorAll("thead th");
    headers.forEach((th, colIdx) => {
      if (th.dataset.sortWired === "true") return;
      th.dataset.sortWired = "true";
      th.tabIndex = 0;
      th.style.cursor = "pointer";
      th.title = "点击或按 Enter/空格排序";
      th.addEventListener("click", () => {
        const tbody = table.querySelector("tbody");
        if (!tbody) return;
        const rows = Array.from(tbody.querySelectorAll("tr"));
        if (rows.length <= 1) return;
        const currentAsc = th.dataset.sortOrder === "asc";
        const newOrder = currentAsc ? "desc" : "asc";
        headers.forEach((h) => {
          delete h.dataset.sortOrder;
          h.removeAttribute("aria-sort");
          const indicator = h.querySelector(".sort-indicator");
          if (indicator) indicator.remove();
        });
        th.dataset.sortOrder = newOrder;
        th.setAttribute("aria-sort", newOrder === "asc" ? "ascending" : "descending");
        const indicator = document.createElement("span");
        indicator.className = "sort-indicator";
        indicator.textContent = newOrder === "asc" ? " ▲" : " ▼";
        th.appendChild(indicator);

        rows.sort((a, b) => {
          const cellA = a.children[colIdx]?.textContent.trim().replace(/[$,%]/g, "") || "";
          const cellB = b.children[colIdx]?.textContent.trim().replace(/[$,%]/g, "") || "";
          const numA = Number(cellA);
          const numB = Number(cellB);
          if (!isNaN(numA) && !isNaN(numB)) {
            return newOrder === "asc" ? numA - numB : numB - numA;
          }
          return newOrder === "asc" ? cellA.localeCompare(cellB) : cellB.localeCompare(cellA);
        });
        tbody.replaceChildren(...rows);
      });
      th.addEventListener("keydown", (event) => {
        if (event.key !== "Enter" && event.key !== " ") return;
        event.preventDefault();
        th.click();
      });
    });
  });
}

export function wireMetricFilters(root) {
  if (!root) return;
  root.querySelectorAll(".metric-filter-tabs").forEach((tabsContainer) => {
    const buttons = tabsContainer.querySelectorAll("button[data-metric-filter]");
    const block = tabsContainer.closest(".live-account-metrics-block");
    if (!block) return;
    const apply = (filter) => {
      buttons.forEach((button) => {
        const active = button.dataset.metricFilter === filter;
        button.classList.toggle("is-active", active);
        button.setAttribute("aria-selected", String(active));
      });
      block.querySelectorAll(".live-metric-card").forEach((card) => {
        card.hidden = filter !== "all" && card.dataset.metricCategory !== filter;
      });
    };
    apply(root.dataset.metricFilter || "all");
    if (tabsContainer.dataset.wired === "true") return;
    tabsContainer.dataset.wired = "true";
    buttons.forEach((btn) => {
      btn.addEventListener("click", () => {
        const filter = btn.dataset.metricFilter;
        root.dataset.metricFilter = filter;
        apply(filter);
        window.dispatchEvent(new Event("resize"));
      });
    });
  });
}

export function wireGlobalShortcuts(shell, poller) {
  window.addEventListener("keydown", (e) => {
    const tag = document.activeElement?.tagName?.toLowerCase();
    if (tag === "input" || tag === "textarea" || tag === "select" || document.activeElement?.isContentEditable) {
      if (e.key === "Escape") {
        document.activeElement.blur();
      }
      return;
    }

    if (e.key >= "1" && e.key <= "4" && !e.ctrlKey && !e.metaKey && !e.altKey) {
      const opsViews = ["overview", "risk", "account", "performance"];
      const targetView = opsViews[Number(e.key) - 1];
      if (targetView && shell?.viewIds?.has(targetView)) {
        e.preventDefault();
        shell.setWorkspace("ops");
        shell.selectView(targetView, { userInitiated: true });
      }
    } else if ((e.key === "r" || e.key === "R") && !e.ctrlKey && !e.metaKey) {
      e.preventDefault();
      poller?.poll(true);
    } else if (e.key === "/" && !e.ctrlKey && !e.metaKey) {
      e.preventDefault();
      const visibleInput = document.querySelector(".card.is-active-view .search-input, .search-input");
      visibleInput?.focus();
    }
  });
}
