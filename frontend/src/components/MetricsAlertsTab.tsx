import { useEffect, useState } from "react";
import {
  Activity,
  Bell,
  Mail,
  MessageSquare,
  Plus,
  Send,
  Trash2,
  TrendingDown,
  TrendingUp,
} from "lucide-react";
import { api } from "../api";
import type {
  AlertChannelsConfig,
  AlertEvent,
  AlertHistoryResponse,
  AlertRule,
  MetricsResponse,
} from "../types";
import { BackpressureGauge, SparklineChart } from "./BentoMetrics";
import { LiquidToggle, SpotlightBentoTile } from "./VectorPrimitives";

interface Props {
  metrics: MetricsResponse | null;
  canOperate: boolean;
  canAdmin: boolean;
  onError: (msg: string) => void;
}

export function MetricsAlertsTab({ metrics, canOperate, canAdmin, onError }: Props) {
  const [channels, setChannels] = useState<AlertChannelsConfig>({
    slack: { enabled: false, webhookUrl: "" },
    teams: { enabled: false, webhookUrl: "" },
    email: { enabled: false, host: "", port: 587, username: "", password: "", from: "", to: [], useTls: true },
  });
  const [emailToText, setEmailToText] = useState("");
  const [rules, setRules] = useState<AlertRule[]>([]);
  const [history, setHistory] = useState<AlertHistoryResponse>({ active: [], history: [] });
  const [saving, setSaving] = useState(false);
  const [testBanner, setTestBanner] = useState<string | null>(null);

  const [newRuleName, setNewRuleName] = useState("");
  const [newRuleMetric, setNewRuleMetric] = useState<AlertRule["metric"]>("total_lag");
  const [newRuleOp, setNewRuleOp] = useState<AlertRule["operator"]>(">");
  const [newRuleThreshold, setNewRuleThreshold] = useState(500);
  const [newRuleSeverity, setNewRuleSeverity] = useState<AlertRule["severity"]>("warning");
  const [newRuleChannels, setNewRuleChannels] = useState<string[]>(["slack", "teams"]);

  const loadAlerts = async () => {
    try {
      const [cfg, hist] = await Promise.all([api.alertsConfig(), api.alertsHistory()]);
      setChannels(cfg.channels);
      setEmailToText((cfg.channels.email.to || []).join(", "));
      setRules(Array.isArray(cfg.rules) ? cfg.rules : []);
      setHistory({
        active: Array.isArray(hist.active) ? hist.active : [],
        history: Array.isArray(hist.history) ? hist.history : [],
      });
    } catch (e) {
      onError(e instanceof Error ? e.message : "Failed to load alerts");
    }
  };

  useEffect(() => {
    void loadAlerts();
  }, []);

  const saveChannels = async () => {
    setSaving(true);
    try {
      const toList = emailToText
        .split(",")
        .map((s) => s.trim())
        .filter(Boolean);
      const res = await api.updateAlertChannels({
        ...channels,
        email: { ...channels.email, to: toList },
      });
      setChannels(res.channels);
      setTestBanner("Alert channel settings saved.");
    } catch (e) {
      onError(e instanceof Error ? e.message : "Failed to save alert channels");
    } finally {
      setSaving(false);
    }
  };

  const handleTest = async (channel: "slack" | "teams" | "email" | "all") => {
    try {
      const ev: AlertEvent = await api.sendTestAlert(channel);
      const summary = ev.deliveries.map((d) => `${d.channel}: ${d.status}${d.error ? ` (${d.error})` : ""}`).join(" · ");
      setTestBanner(`Test sent — ${summary}`);
      await loadAlerts();
    } catch (e) {
      onError(e instanceof Error ? e.message : "Test alert failed");
    }
  };

  const handleAddRule = async () => {
    if (!newRuleName.trim()) return;
    try {
      await api.upsertAlertRule({
        id: "",
        name: newRuleName.trim(),
        metric: newRuleMetric,
        operator: newRuleOp,
        threshold: newRuleThreshold,
        severity: newRuleSeverity,
        enabled: true,
        cooldownSec: 300,
        channels: newRuleChannels,
      });
      setNewRuleName("");
      await loadAlerts();
    } catch (e) {
      onError(e instanceof Error ? e.message : "Failed to create alert rule");
    }
  };

  const toggleRule = async (rule: AlertRule) => {
    try {
      await api.upsertAlertRule({ ...rule, enabled: !rule.enabled });
      await loadAlerts();
    } catch (e) {
      onError(e instanceof Error ? e.message : "Failed to update rule");
    }
  };

  const deleteRule = async (id: string) => {
    try {
      await api.deleteAlertRule(id);
      await loadAlerts();
    } catch (e) {
      onError(e instanceof Error ? e.message : "Failed to delete rule");
    }
  };

  const latest = metrics?.latest;
  const pts = metrics?.history ?? [];
  const pressureTileClass =
    latest?.backpressureStatus === "critical"
      ? "bento-tile-bad"
      : latest?.backpressureStatus === "elevated"
      ? "bento-tile-accent"
      : "bento-tile";

  return (
    <div className="space-y-6">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <h1 className="text-[24px] font-medium text-[var(--color-ink)]">
            Metrics, backpressure &amp; alerts
          </h1>
          <p className="text-[14px] text-[var(--color-muted)]">
            Live 5-second protocol telemetry, Prometheus exporter, and Slack / Teams / Email alerting
          </p>
        </div>
        <div className="flex items-center gap-2">
          <a
            href="/api/metrics/prometheus"
            target="_blank"
            rel="noreferrer"
            className="btn-secondary flex h-9 items-center gap-2 px-3 text-[12px] text-[var(--color-cool)]"
          >
            <Activity className="h-3.5 w-3.5" />
            Prometheus scrape
          </a>
          <button
            onClick={() => void handleTest("all")}
            disabled={!canOperate}
            className="btn-primary flex h-9 items-center gap-1.5 px-3.5 text-[13px] disabled:opacity-40"
          >
            <Send className="h-3.5 w-3.5" />
            Test all alerts
          </button>
        </div>
      </div>

      {testBanner && (
        <div className="rounded-[var(--radius-control)] border border-[var(--color-cool)] bg-[var(--color-cool-soft)] px-4 py-2 text-[13px] text-[var(--color-ink)]">
          {testBanner}
        </div>
      )}

      {/* Bento Monitoring Grid */}
      <div className="grid grid-cols-1 gap-4 md:grid-cols-2 lg:grid-cols-4">
        <div className={`${pressureTileClass} flex flex-col justify-between p-5 lg:col-span-1 lg:row-span-2`}>
          <div className="flex items-center justify-between">
            <span className="text-[13px] font-medium text-[var(--color-muted)]">
              Backpressure
            </span>
            <span className="font-measured text-[11px] text-[var(--color-muted)]">
              0–100
            </span>
          </div>
          <div className="my-4">
            <BackpressureGauge
              score={latest?.backpressureScore ?? 0}
              status={latest?.backpressureStatus ?? "nominal"}
              lagDelta={latest?.lagDeltaPerSec ?? 0}
            />
          </div>
          <div className="grid grid-cols-2 gap-2 border-t border-[var(--color-rule)] pt-3 text-[12px]">
            <div>
              <div className="text-[var(--color-muted)]">Lag velocity</div>
              <div className="font-measured text-[var(--color-ink)]">
                {latest?.lagDeltaPerSec ?? 0}/s
              </div>
            </div>
            <div>
              <div className="text-[var(--color-muted)]">Partition skew</div>
              <div className="font-measured text-[var(--color-cool)]">
                {latest?.partitionSkewRatio ?? 0}x
              </div>
            </div>
          </div>
        </div>

        <div className="bento-tile-cool p-5 lg:col-span-2">
          <SparklineChart
            label="Consumer lag trend (5m window)"
            values={pts.map((p) => p.totalConsumerLag)}
            color="var(--color-accent)"
            height={92}
          />
        </div>

        <div className="bento-tile flex flex-col justify-between p-5">
          <div className="text-[13px] text-[var(--color-muted)]">Broker TCP RTT</div>
          <div className="font-measured mt-2 text-[28px] text-[var(--color-cool)]">
            {latest?.brokerLatencyMs ?? 0}
            <span className="ml-1 text-[13px] text-[var(--color-muted)]">ms</span>
          </div>
          <div className="mt-1 font-measured text-[12px] text-[var(--color-muted)]">
            max {latest?.maxBrokerLatencyMs ?? 0} ms · ctrl {latest?.activeControllerCount ?? 0}
          </div>
        </div>

        <div className="bento-tile p-5 lg:col-span-2">
          <SparklineChart
            label="Ingest throughput (msg/s)"
            values={pts.map((p) => p.messagesInPerSec)}
            color="var(--color-cool)"
            unit=" msg/s"
            height={80}
          />
        </div>

        <div className="bento-tile flex flex-col justify-between p-5">
          <div className="text-[13px] text-[var(--color-muted)]">ISR &amp; offline</div>
          <div
            className="font-measured mt-2 text-[28px]"
            style={{
              color:
                (latest?.offlinePartitionCount ?? 0) > 0
                  ? "var(--color-bad)"
                  : (latest?.isrHealthPercent ?? 100) < 100
                  ? "var(--color-accent)"
                  : "var(--color-ok)",
            }}
          >
            {latest?.isrHealthPercent ?? 100}%
          </div>
          <div className="mt-1 font-measured text-[12px] text-[var(--color-muted)]">
            {latest?.offlinePartitionCount ?? 0} offline · {latest?.estimatedLagSeconds ?? 0}s est lag
          </div>
        </div>
      </div>

      <div className="grid grid-cols-2 gap-4 sm:grid-cols-4">
        <div className="bento-tile p-4">
          <div className="text-[12px] text-[var(--color-muted)]">Active controllers</div>
          <div
            className="font-measured mt-1 text-[22px]"
            style={{
              color: (latest?.activeControllerCount ?? 0) === 1 ? "var(--color-ok)" : "var(--color-bad)",
            }}
          >
            {latest?.activeControllerCount ?? 0}
          </div>
        </div>
        <div className="bento-tile p-4">
          <div className="text-[12px] text-[var(--color-muted)]">Offline partitions</div>
          <div
            className="font-measured mt-1 text-[22px]"
            style={{
              color: (latest?.offlinePartitionCount ?? 0) === 0 ? "var(--color-ok)" : "var(--color-bad)",
            }}
          >
            {latest?.offlinePartitionCount ?? 0}
          </div>
        </div>
        <div className="bento-tile p-4">
          <div className="text-[12px] text-[var(--color-muted)]">Est. lag duration</div>
          <div className="font-measured mt-1 text-[22px] text-[var(--color-cool)]">
            {latest?.estimatedLagSeconds ?? 0}s
          </div>
        </div>
        <div className="bento-tile p-4">
          <div className="text-[12px] text-[var(--color-muted)]">Active alerts</div>
          <div
            className="font-measured mt-1 text-[22px]"
            style={{
              color: history.active.length > 0 ? "var(--color-bad)" : "var(--color-ok)",
            }}
          >
            {history.active.length}
          </div>
        </div>
      </div>

      {/* Topic Volume & Lag Velocity */}
      <div className="grid grid-cols-1 gap-4 lg:grid-cols-2">
        <section className="bento-tile overflow-hidden">
          <div className="border-b border-[var(--color-rule)] px-4 py-3">
            <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
              Consumer lag velocity
            </h2>
          </div>
          <div className="divide-y divide-[var(--color-rule)] text-[13px]">
            {(latest?.topGroups ?? []).map((g) => (
              <div key={g.groupId} className="flex items-center justify-between px-4 py-2.5">
                <div className="min-w-0">
                  <div className="font-measured truncate text-[var(--color-ink)]">{g.groupId}</div>
                  <div className="text-[11px] text-[var(--color-muted)]">
                    {g.state} · {g.members} members
                  </div>
                </div>
                <div className="flex items-center gap-3 font-measured text-[12px]">
                  <span
                    className="flex items-center gap-1"
                    style={{
                      color:
                        g.trend === "growing"
                          ? "var(--color-bad)"
                          : g.trend === "draining"
                          ? "var(--color-ok)"
                          : "var(--color-muted)",
                    }}
                  >
                    {g.trend === "growing" && <TrendingUp className="h-3.5 w-3.5" />}
                    {g.trend === "draining" && <TrendingDown className="h-3.5 w-3.5" />}
                    {g.lagDeltaPerSec}/s
                  </span>
                  <span
                    className="rounded-[var(--radius-chip)] px-2 py-0.5"
                    style={{
                      backgroundColor: g.totalLag > 0 ? "var(--color-accent-soft)" : "var(--color-ok-soft)",
                      color: g.totalLag > 0 ? "var(--color-accent)" : "var(--color-ok)",
                    }}
                  >
                    {g.totalLag} lag
                  </span>
                </div>
              </div>
            ))}
            {(latest?.topGroups?.length ?? 0) === 0 && (
              <div className="p-4 text-[13px] text-[var(--color-muted)]">No consumer groups observed yet.</div>
            )}
          </div>
        </section>

        <section className="bento-tile overflow-hidden">
          <div className="border-b border-[var(--color-rule)] px-4 py-3">
            <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
              Topic volume &amp; rate
            </h2>
          </div>
          <div className="divide-y divide-[var(--color-rule)] text-[13px]">
            {(latest?.topTopics ?? []).map((t) => (
              <div key={t.name} className="flex items-center justify-between px-4 py-2.5">
                <div className="min-w-0">
                  <div className="font-measured truncate text-[var(--color-ink)]">{t.name}</div>
                  <div className="text-[11px] text-[var(--color-muted)]">
                    {t.partitions} partitions · {t.underReplicated} under-replicated
                  </div>
                </div>
                <div className="flex items-center gap-3 font-measured text-[12px]">
                  <span className="text-[var(--color-cool)]">{t.messagesPerSec} msg/s</span>
                  <span className="text-[var(--color-ink-2)]">{t.messageCount} msgs</span>
                </div>
              </div>
            ))}
            {(latest?.topTopics?.length ?? 0) === 0 && (
              <div className="p-4 text-[13px] text-[var(--color-muted)]">No topic metrics observed yet.</div>
            )}
          </div>
        </section>
      </div>

      {/* Alert Channels: Slack + Teams + Email */}
      <div className="space-y-3">
        <div className="flex items-center justify-between">
          <h2 className="text-[16px] font-medium text-[var(--color-ink)]">
            Alert delivery channels
          </h2>
          <button
            onClick={() => void saveChannels()}
            disabled={!canAdmin || saving}
            className="btn-primary h-9 px-4 text-[13px] disabled:opacity-40"
          >
            {saving ? "Saving..." : "Save channels"}
          </button>
        </div>

        <div className="grid grid-cols-1 gap-4 lg:grid-cols-3">
          {/* Slack */}
          <SpotlightBentoTile className="bento-tile space-y-3 p-4">
            <div className="flex items-center justify-between">
              <div className="flex items-center gap-2 font-medium text-[var(--color-ink)]">
                <MessageSquare className="h-4 w-4 text-[var(--color-cool)]" />
                Slack
              </div>
              <LiquidToggle
                label="Enable Slack alerts"
                checked={channels.slack.enabled}
                onChange={(next) =>
                  setChannels({ ...channels, slack: { ...channels.slack, enabled: next } })
                }
              />
            </div>
            <input
              type="password"
              value={channels.slack.webhookUrl || ""}
              onChange={(e) =>
                setChannels({ ...channels, slack: { ...channels.slack, webhookUrl: e.target.value } })
              }
              placeholder={channels.slack.hasSecret ? "Webhook saved (leave blank to keep)" : "https://hooks.slack.com/services/..."}
              className="surface-well font-measured h-9 w-full px-3 text-[12px]"
            />
            <button
              onClick={() => void handleTest("slack")}
              disabled={!canOperate}
              className="btn-secondary h-8 px-3 text-[12px] disabled:opacity-40"
            >
              Send test Slack alert
            </button>
          </SpotlightBentoTile>

          {/* Teams */}
          <SpotlightBentoTile className="bento-tile space-y-3 p-4">
            <div className="flex items-center justify-between">
              <div className="flex items-center gap-2 font-medium text-[var(--color-ink)]">
                <Bell className="h-4 w-4 text-[var(--color-accent)]" />
                Microsoft Teams
              </div>
              <LiquidToggle
                label="Enable Microsoft Teams alerts"
                checked={channels.teams.enabled}
                onChange={(next) =>
                  setChannels({ ...channels, teams: { ...channels.teams, enabled: next } })
                }
              />
            </div>
            <input
              type="password"
              value={channels.teams.webhookUrl || ""}
              onChange={(e) =>
                setChannels({ ...channels, teams: { ...channels.teams, webhookUrl: e.target.value } })
              }
              placeholder={channels.teams.hasSecret ? "Webhook saved (leave blank to keep)" : "https://outlook.office.com/webhook/..."}
              className="surface-well font-measured h-9 w-full px-3 text-[12px]"
            />
            <button
              onClick={() => void handleTest("teams")}
              disabled={!canOperate}
              className="btn-secondary h-8 px-3 text-[12px] disabled:opacity-40"
            >
              Send test Teams alert
            </button>
          </SpotlightBentoTile>

          {/* Email SMTP */}
          <SpotlightBentoTile className="bento-tile space-y-2.5 p-4">
            <div className="flex items-center justify-between">
              <div className="flex items-center gap-2 font-medium text-[var(--color-ink)]">
                <Mail className="h-4 w-4 text-[var(--color-ok)]" />
                Email (SMTP)
              </div>
              <LiquidToggle
                label="Enable email alerts"
                checked={channels.email.enabled}
                onChange={(next) =>
                  setChannels({ ...channels, email: { ...channels.email, enabled: next } })
                }
              />
            </div>
            <div className="grid grid-cols-[minmax(0,1fr)_80px] gap-2">
              <input
                value={channels.email.host || ""}
                onChange={(e) =>
                  setChannels({ ...channels, email: { ...channels.email, host: e.target.value } })
                }
                placeholder="smtp.gmail.com"
                className="surface-well font-measured h-8 px-2.5 text-[12px]"
              />
              <input
                type="number"
                value={channels.email.port || 587}
                onChange={(e) =>
                  setChannels({ ...channels, email: { ...channels.email, port: Number(e.target.value) } })
                }
                className="surface-well font-measured h-8 px-2.5 text-[12px]"
              />
            </div>
            <div className="grid grid-cols-2 gap-2">
              <input
                value={channels.email.username || ""}
                onChange={(e) =>
                  setChannels({ ...channels, email: { ...channels.email, username: e.target.value } })
                }
                placeholder="SMTP user"
                className="surface-well font-measured h-8 px-2.5 text-[12px]"
              />
              <input
                type="password"
                value={channels.email.password || ""}
                onChange={(e) =>
                  setChannels({ ...channels, email: { ...channels.email, password: e.target.value } })
                }
                placeholder={channels.email.hasSecret ? "Password saved" : "SMTP password"}
                className="surface-well font-measured h-8 px-2.5 text-[12px]"
              />
            </div>
            <input
              value={emailToText}
              onChange={(e) => setEmailToText(e.target.value)}
              placeholder="oncall@company.com, sre@company.com"
              className="surface-well font-measured h-8 w-full px-2.5 text-[12px]"
            />
            <button
              onClick={() => void handleTest("email")}
              disabled={!canOperate}
              className="btn-secondary h-8 px-3 text-[12px] disabled:opacity-40"
            >
              Send test email
            </button>
          </SpotlightBentoTile>
        </div>
      </div>

      {/* Alert Rules */}
      <section className="bento-tile overflow-hidden">
        <div className="flex flex-wrap items-center justify-between gap-2 border-b border-[var(--color-rule)] px-4 py-3">
          <h2 className="text-[15px] font-medium text-[var(--color-ink)]">Alert rules</h2>
          <div className="flex flex-wrap items-center gap-2 text-[12px]">
            <input
              value={newRuleName}
              onChange={(e) => setNewRuleName(e.target.value)}
              placeholder="New rule name"
              className="surface-well h-8 px-2.5"
            />
            <select
              value={newRuleMetric}
              onChange={(e) => setNewRuleMetric(e.target.value as AlertRule["metric"])}
              className="surface-well h-8 px-2"
            >
              <option value="total_lag">total_lag</option>
              <option value="backpressure_score">backpressure_score</option>
              <option value="under_replicated">under_replicated</option>
              <option value="offline_partitions">offline_partitions</option>
              <option value="broker_latency_ms">broker_latency_ms</option>
              <option value="lag_delta_per_sec">lag_delta_per_sec</option>
              <option value="broker_disconnected">broker_disconnected</option>
            </select>
            <select
              value={newRuleOp}
              onChange={(e) => setNewRuleOp(e.target.value as AlertRule["operator"])}
              className="surface-well h-8 px-2"
            >
              <option value=">">&gt;</option>
              <option value=">=">&gt;=</option>
              <option value="==">==</option>
            </select>
            <input
              type="number"
              value={newRuleThreshold}
              onChange={(e) => setNewRuleThreshold(Number(e.target.value))}
              className="surface-well font-measured h-8 w-20 px-2"
            />
            <select
              value={newRuleSeverity}
              onChange={(e) => setNewRuleSeverity(e.target.value as AlertRule["severity"])}
              className="surface-well h-8 px-2"
            >
              <option value="info">info</option>
              <option value="warning">warning</option>
              <option value="critical">critical</option>
            </select>
            <button
              onClick={() => {
                setNewRuleChannels(["slack", "teams", "email"]);
                void handleAddRule();
              }}
              disabled={!canAdmin}
              className="btn-secondary flex h-8 items-center gap-1 px-2.5 disabled:opacity-40"
            >
              <Plus className="h-3.5 w-3.5" /> Add
            </button>
          </div>
        </div>
        <div className="divide-y divide-[var(--color-rule)] text-[13px]">
          {rules.map((r) => (
            <div key={r.id} className="flex flex-wrap items-center justify-between gap-3 px-4 py-2.5">
              <div className="flex items-center gap-3">
                <LiquidToggle
                  label={`Toggle rule ${r.name}`}
                  checked={r.enabled}
                  disabled={!canAdmin}
                  onChange={() => void toggleRule(r)}
                />
                <div>
                  <div className="font-medium text-[var(--color-ink)]">{r.name}</div>
                  <div className="font-measured text-[11px] text-[var(--color-muted)]">
                    {r.metric} {r.operator} {r.threshold} · channels: {(r.channels || []).join(", ")}
                  </div>
                </div>
              </div>
              <div className="flex items-center gap-2">
                <span
                  className="rounded-[var(--radius-chip)] px-2 py-0.5 text-[11px] uppercase"
                  style={{
                    backgroundColor:
                      r.severity === "critical"
                        ? "var(--color-bad-soft)"
                        : r.severity === "warning"
                        ? "var(--color-accent-soft)"
                        : "var(--color-cool-soft)",
                    color:
                      r.severity === "critical"
                        ? "var(--color-bad)"
                        : r.severity === "warning"
                        ? "var(--color-accent)"
                        : "var(--color-cool)",
                  }}
                >
                  {r.severity}
                </span>
                <button
                  onClick={() => void deleteRule(r.id)}
                  disabled={!canAdmin}
                  className="btn-secondary flex h-7 w-7 items-center justify-center text-[var(--color-bad)] disabled:opacity-40"
                  aria-label={`Delete rule ${r.name}`}
                >
                  <Trash2 className="h-3 w-3" />
                </button>
              </div>
            </div>
          ))}
        </div>
      </section>

      {/* Alert Delivery History */}
      <section className="bento-tile overflow-hidden">
        <div className="border-b border-[var(--color-rule)] px-4 py-3">
          <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
            Recent alert activity
          </h2>
        </div>
        {history.history.length > 0 ? (
          <div className="divide-y divide-[var(--color-rule)] font-measured text-[12px]">
            {history.history.slice(0, 15).map((ev) => (
              <div key={ev.id} className="flex flex-wrap items-center justify-between gap-2 px-4 py-2.5">
                <div className="min-w-0">
                  <div className="text-[var(--color-ink)]">{ev.message}</div>
                  <div className="text-[11px] text-[var(--color-muted)]">
                    {new Date(ev.timestamp).toLocaleTimeString()} ·{" "}
                    {(ev.deliveries || []).map((d) => `${d.channel}:${d.status}`).join(" | ")}
                  </div>
                </div>
                <span className="rounded-[var(--radius-chip)] bg-[var(--color-paper-3)] px-2 py-0.5 text-[11px] uppercase text-[var(--color-cool)]">
                  {ev.type}
                </span>
              </div>
            ))}
          </div>
        ) : (
          <div className="p-4 text-[13px] text-[var(--color-muted)]">
            No alert events recorded yet. Configure Slack, Teams, or Email above or click Test all alerts.
          </div>
        )}
      </section>
    </div>
  );
}
