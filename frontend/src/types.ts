export interface BrokerInfo {
  nodeId: number;
  host: string;
  port: number;
  rack?: string;
}

export interface SecurityConfig {
  protocol?: "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL";
  saslMechanism?:
    | "PLAIN"
    | "SCRAM-SHA-256"
    | "SCRAM-SHA-512"
    | "AWS_MSK_IAM"
    | "OAUTHBEARER";
  username?: string;
  password?: string;
  tlsSkipVerify?: boolean;
  awsRegion?: string;
  awsProfile?: string;
  awsRoleArn?: string;
  oauthTokenUrl?: string;
  oauthClientId?: string;
  oauthClientSecret?: string;
  oauthScope?: string;
  oauthStaticToken?: string;
  hasCredentials?: boolean;
}

export interface AuthConfig {
  authEnabled: boolean;
  issuerUrl: string;
  clientId: string;
}

export type RBACRole = "viewer" | "operator" | "admin" | "";

export interface Principal {
  sub: string;
  username: string;
  email?: string;
  roles: string[];
  effectiveRole: RBACRole;
  authenticated: boolean;
  authEnabled: boolean;
}

export interface AuditEntry {
  timestamp: string;
  actor: string;
  role: string;
  method: string;
  path: string;
  action: string;
  status: number;
  source: string;
}

export interface ClusterProfile {
  id: string;
  name: string;
  brokers: string[];
  security?: SecurityConfig;
  schemaRegistryUrl?: string;
  kafkaConnectUrl?: string;
  active: boolean;
}

export interface DiagnosticResult {
  broker: string;
  reachable: boolean;
  latencyMs: number;
  error?: string;
}

export interface ClusterOverview {
  clusterName: string;
  brokers: BrokerInfo[];
  controllerId: number;
  topicCount: number;
  internalTopicCount: number;
  partitionCount: number;
  underReplicatedCount: number;
  consumerGroupCount: number;
  totalConsumerLag: number;
  connected: boolean;
  error?: string;
}

export interface TopicSummary {
  name: string;
  internal: boolean;
  partitions: number;
  replicationFactor: number;
  messageCount: number;
  underReplicated: number;
}

export interface PartitionDetail {
  partition: number;
  leader: number;
  replicas: number[];
  isr: number[];
  lowOffset: number;
  highOffset: number;
}

export interface TopicDetail {
  name: string;
  internal: boolean;
  partitions: PartitionDetail[];
  configs: Record<string, string>;
}

export interface MessageRecord {
  topic: string;
  partition: number;
  offset: number;
  timestamp: string;
  key: string;
  value: string;
  headers?: Record<string, string>;
}

export interface ConsumerPartitionLag {
  topic: string;
  partition: number;
  currentOffset: number;
  logEndOffset: number;
  lag: number;
}

export interface ConsumerGroupSummary {
  groupId: string;
  state: string;
  protocolType: string;
  members: number;
  totalLag: number;
  offsets: ConsumerPartitionLag[];
}

export interface ACLSummary {
  resourceType: string;
  resourceName: string;
  patternType: string;
  principal: string;
  host: string;
  operation: string;
  permission: string;
}

export interface InsightResponse {
  answer: string;
  provider: string;
  model: string;
  piiRedacted: boolean;
  fallbackUsed: boolean;
}

export interface MCPTool {
  name: string;
  description: string;
}

export interface TopicMetric {
  name: string;
  partitions: number;
  messageCount: number;
  messagesPerSec: number;
  underReplicated: number;
}

export interface GroupMetric {
  groupId: string;
  state: string;
  members: number;
  totalLag: number;
  lagDeltaPerSec: number;
  trend: "growing" | "draining" | "steady";
}

export interface MetricsSnapshot {
  timestamp: string;
  clusterName: string;
  connected: boolean;
  brokersOnline: number;
  activeControllerCount: number;
  topicCount: number;
  partitionCount: number;
  underReplicatedCount: number;
  offlinePartitionCount: number;
  isrHealthPercent: number;
  isrShrinks: number;
  consumerGroupCount: number;
  totalMessages: number;
  messagesInPerSec: number;
  totalConsumerLag: number;
  lagDeltaPerSec: number;
  estimatedLagSeconds: number;
  brokerLatencyMs: number;
  maxBrokerLatencyMs: number;
  partitionSkewRatio: number;
  backpressureScore: number;
  backpressureStatus: "nominal" | "elevated" | "critical";
  topTopics: TopicMetric[];
  topGroups: GroupMetric[];
}

export interface MetricsHistoryPoint {
  timestamp: string;
  messagesInPerSec: number;
  totalConsumerLag: number;
  lagDeltaPerSec: number;
  brokerLatencyMs: number;
  backpressureScore: number;
  underReplicated: number;
}

export interface MetricsResponse {
  latest: MetricsSnapshot;
  history: MetricsHistoryPoint[];
}

export interface AlertSlackConfig {
  enabled: boolean;
  webhookUrl?: string;
  hasSecret?: boolean;
}

export interface AlertTeamsConfig {
  enabled: boolean;
  webhookUrl?: string;
  hasSecret?: boolean;
}

export interface AlertEmailConfig {
  enabled: boolean;
  host?: string;
  port?: number;
  username?: string;
  password?: string;
  from?: string;
  to?: string[];
  useTls?: boolean;
  hasSecret?: boolean;
}

export interface AlertChannelsConfig {
  slack: AlertSlackConfig;
  teams: AlertTeamsConfig;
  email: AlertEmailConfig;
}

export interface AlertRule {
  id: string;
  name: string;
  metric:
    | "total_lag"
    | "backpressure_score"
    | "under_replicated"
    | "offline_partitions"
    | "broker_latency_ms"
    | "lag_delta_per_sec"
    | "broker_disconnected";
  operator: ">" | ">=" | "==";
  threshold: number;
  severity: "info" | "warning" | "critical";
  enabled: boolean;
  cooldownSec: number;
  channels: string[];
}

export interface AlertDeliveryResult {
  channel: string;
  status: "sent" | "failed" | "skipped";
  error?: string;
}

export interface AlertEvent {
  id: string;
  timestamp: string;
  ruleId: string;
  ruleName: string;
  severity: string;
  clusterName: string;
  metric: string;
  value: number;
  threshold: number;
  message: string;
  type: "fired" | "resolved" | "test";
  deliveries: AlertDeliveryResult[];
}

export interface AlertConfigResponse {
  channels: AlertChannelsConfig;
  rules: AlertRule[];
}

export interface AlertHistoryResponse {
  active: AlertEvent[];
  history: AlertEvent[];
}
