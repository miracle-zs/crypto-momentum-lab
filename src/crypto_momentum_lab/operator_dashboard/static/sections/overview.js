import {
  asNumber,
  esc,
  relAge,
  relToNow,
  statusClass,
  statusSlug,
} from "../dashboard-formatters.js";
import { blockTitle, emptyBox, pill, tile } from "../dashboard-ui.js";

export function renderOverview(data) {
  const services = data.services;
  const accountStatuses = data.account_statuses;
  const haltCount = data.active_halt_count;
  const tiles = `<div class="tile-grid">
    ${tile("数据库", data.database_status, "PostgreSQL 只读", statusSlug(data.database_status) === "READY" ? "pos" : "warn")}
    ${tile("活跃停机", haltCount, haltCount ? "入场信号已阻断" : "正常无停机", haltCount ? "neg" : "")}
  </div>`;
  const serviceRows = services.map((service) => {
    const age = service.age_seconds;
    const freshness = age == null ? 0 : Math.max(6, 100 - Math.min(100, (age / 120) * 100));
    return `<div class="service-row">
      <b>${esc(service.name)}</b>
      <span class="service-meter"><i data-service-meter="${esc(service.name)}" class="${statusClass(service.status)}" style="width:${freshness.toFixed(0)}%"></i></span>
      <span class="service-age num" data-service-age="${esc(service.name)}">${age == null ? "未知" : relAge(age)}</span>
      ${pill(service.status)}
    </div>`;
  }).join("");
  const accountRows = accountStatuses.map((account, index) => `<a class="overview-account-status-card" href="#account?account=${esc(encodeURIComponent(account.account_label))}" aria-label="查看${esc(account.account_label)}账户详情">
    <span class="overview-account-status-top"><span>LIVE ${String(index + 1).padStart(2, "0")}</span>${pill(account.status)}</span>
    <strong>${esc(account.account_label)}</strong>
    <small>${esc(account.strategy_name || "未关联策略")} · ${esc(account.strategy_state || account.readiness || "状态未知")}</small>
    <span class="overview-account-status-foot"><small>同步 ${esc(relToNow(account.observed_at))}</small><span class="overview-account-cta" aria-hidden="true">查看详情 →</span></span>
  </a>`).join("");
  const accountBlock = accountStatuses.length
    ? `${blockTitle("实盘集群状态", "LIVE FLEET", `<span class="num muted">${accountStatuses.length} 个账户</span>`)}<div class="overview-account-status-grid">${accountRows}</div>`
    : "";
  const body = `${tiles}
    ${accountBlock}
    ${blockTitle("服务心跳", "SERVICES", `<span class="num muted">${services.length} 个监控项</span>`)}
    <div class="service-list">${serviceRows || emptyBox("暂无活跃心跳")}</div>`;
  return [haltCount ? "HALTED" : data.database_status, body];
}

export function updateOverviewDynamic(section, data) {
  if (!section || !Array.isArray(data?.services)) return;
  const services = new Map(
    data.services.map((service) => [String(service.name), service]),
  );
  section.querySelectorAll("[data-service-age]").forEach((element) => {
    const service = services.get(element.dataset.serviceAge);
    if (!service) return;
    const observedAt = new Date(service.observed_at || "").getTime();
    const age = Number.isFinite(observedAt)
      ? Math.max(0, (Date.now() - observedAt) / 1000)
      : asNumber(service.age_seconds);
    element.textContent = age == null ? "未知" : relAge(age);
    const meter = element.closest(".service-row")?.querySelector("[data-service-meter]");
    if (meter && age != null) {
      const freshness = Math.max(6, 100 - Math.min(100, (age / 120) * 100));
      meter.style.width = `${freshness.toFixed(0)}%`;
    }
  });
}
