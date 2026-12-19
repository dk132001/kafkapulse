import { getValidAccessToken } from "./auth";
import type {
  ACLSummary,
  AlertChannelsConfig,
  AlertConfigResponse,
  AlertEvent,
  AlertHistoryResponse,
  AlertRule,
  AuditEntry,
  AuthConfig,
  ClusterOverview,
  ClusterProfile,
  ConsumerGroupSummary,
  DiagnosticResult,
  InsightResponse,
  MCPTool,
  MessageRecord,
  MetricsResponse,
  Principal,
  TopicDetail,
  TopicSummary,
} from "./types";

let cachedAuthConfig: AuthConfig | undefined;

export function setAuthConfigCache(cfg: AuthConfig) {
  cachedAuthConfig = cfg;
}

async function request<T>(url: string, init?: RequestInit): Promise<T> {
  const token = await getValidAccessToken(cachedAuthConfig);
  const headers: Record<string, string> = {
    "Content-Type": "application/json",
    ...(init?.headers as Record<string, string> | undefined),
  };
  if (token) {
    headers.Authorization = `Bearer ${token}`;
  }
  const res = await fetch(url, {
    ...init,
    headers,
  });
  const data = await res.json();
  if (!res.ok) {
    throw new Error(data?.error || `HTTP ${res.status}`);
  }
  return data as T;
}

export async function buildTailUrl(topic: string): Promise<string> {
  const base = `/api/topics/${encodeURIComponent(topic)}/tail`;
  const token = await getValidAccessToken(cachedAuthConfig);
  return token ? `${base}?access_token=${encodeURIComponent(token)}` : base;
}

export const api = {
  authConfig: () => request<AuthConfig>("/api/auth/config"),
  authMe: () => request<Principal>("/api/auth/me"),
  auditLog: (limit = 50) => request<AuditEntry[]>(`/api/audit?limit=${limit}`),
  overview: () => request<ClusterOverview>("/api/overview"),
  listClusters: () => request<ClusterProfile[]>("/api/clusters"),
  switchCluster: (profile: Omit<ClusterProfile, "active">) =>
    request<ClusterProfile[]>("/api/clusters", {
      method: "POST",
      body: JSON.stringify(profile),
    }),
  deleteCluster: (id: string) =>
    request<ClusterProfile[]>(`/api/clusters/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  diagnostics: (brokers: string[]) =>
    request<DiagnosticResult[]>("/api/diagnostics", {
      method: "POST",
      body: JSON.stringify({ brokers }),
    }),
  listTopics: (internal = false) =>
    request<TopicSummary[]>(`/api/topics?internal=${internal}`),
  createTopic: (name: string, partitions: number, replicationFactor: number) =>
    request<{ created: string }>("/api/topics", {
      method: "POST",
      body: JSON.stringify({ name, partitions, replicationFactor }),
    }),
  deleteTopic: (name: string) =>
    request<{ deleted: string }>(`/api/topics/${encodeURIComponent(name)}`, {
      method: "DELETE",
    }),
  describeTopic: (name: string) =>
    request<TopicDetail>(`/api/topics/${encodeURIComponent(name)}`),
  browseMessages: (name: string, limit = 50) =>
    request<MessageRecord[]>(
      `/api/topics/${encodeURIComponent(name)}/messages?limit=${limit}&from=end`
    ),
  produceMessage: (
    name: string,
    key: string,
    value: string,
    headers?: Record<string, string>,
    count = 1
  ) =>
    request<MessageRecord | MessageRecord[]>(
      `/api/topics/${encodeURIComponent(name)}/produce`,
      {
        method: "POST",
        body: JSON.stringify({ key, value, headers, count }),
      }
    ),
  consumerGroups: () => request<ConsumerGroupSummary[]>("/api/consumer-groups"),
  resetGroupOffsets: (
    groupId: string,
    topic: string,
    mode: "earliest" | "latest" | "offset",
    offset = 0
  ) =>
    request<{ reset: string }>(
      `/api/consumer-groups/${encodeURIComponent(groupId)}/reset`,
      {
        method: "POST",
        body: JSON.stringify({ topic, mode, offset }),
      }
    ),
  deleteGroup: (groupId: string) =>
    request<{ deleted: string }>(
      `/api/consumer-groups/${encodeURIComponent(groupId)}`,
      { method: "DELETE" }
    ),
  listACLs: () => request<ACLSummary[]>("/api/acls"),
  listSchemas: () =>
    request<{ configured: boolean; subjects: string[] }>("/api/schemas"),
  getSchema: (subject: string) =>
    request<Record<string, unknown>>(
      `/api/schemas/${encodeURIComponent(subject)}`
    ),
  listConnectors: () =>
    request<{ configured: boolean; connectors: Record<string, unknown> }>(
      "/api/connect/connectors"
    ),
  restartConnector: (name: string) =>
    request<{ restarted: string }>(
      `/api/connect/connectors/${encodeURIComponent(name)}/restart`,
      { method: "POST" }
    ),
  askAI: (question: string, topic?: string) =>
    request<InsightResponse>("/api/ai/insights", {
      method: "POST",
      body: JSON.stringify({ question, topic }),
    }),
  mcpTools: () =>
    request<{ readOnly: boolean; tools: MCPTool[] }>("/mcp/tools"),
  metrics: () => request<MetricsResponse>("/api/metrics"),
  alertsConfig: () => request<AlertConfigResponse>("/api/alerts/config"),
  updateAlertChannels: (channels: AlertChannelsConfig) =>
    request<AlertConfigResponse>("/api/alerts/config", {
      method: "PUT",
      body: JSON.stringify(channels),
    }),
  upsertAlertRule: (rule: AlertRule) =>
    request<AlertRule>("/api/alerts/rules", {
      method: "POST",
      body: JSON.stringify(rule),
    }),
  deleteAlertRule: (id: string) =>
    request<{ deleted: string }>(`/api/alerts/rules/${encodeURIComponent(id)}`, {
      method: "DELETE",
    }),
  alertsHistory: () => request<AlertHistoryResponse>("/api/alerts/history"),
  sendTestAlert: (channel: "slack" | "teams" | "email" | "all") =>
    request<AlertEvent>("/api/alerts/test", {
      method: "POST",
      body: JSON.stringify({ channel }),
    }),
};
