import type {
  ACLSummary,
  ClusterOverview,
  ClusterProfile,
  ConsumerGroupSummary,
  DiagnosticResult,
  InsightResponse,
  MCPTool,
  MessageRecord,
  TopicDetail,
  TopicSummary,
} from "./types";

async function request<T>(url: string, init?: RequestInit): Promise<T> {
  const res = await fetch(url, {
    headers: { "Content-Type": "application/json" },
    ...init,
  });
  const data = await res.json();
  if (!res.ok) {
    throw new Error(data?.error || `HTTP ${res.status}`);
  }
  return data as T;
}

export const api = {
  overview: () => request<ClusterOverview>("/api/overview"),
  listClusters: () => request<ClusterProfile[]>("/api/clusters"),
  switchCluster: (profile: Omit<ClusterProfile, "active">) =>
    request<ClusterProfile[]>("/api/clusters", {
      method: "POST",
      body: JSON.stringify(profile),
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
};
