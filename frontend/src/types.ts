export interface BrokerInfo {
  nodeId: number;
  host: string;
  port: number;
  rack?: string;
}

export interface SecurityConfig {
  protocol?: "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL";
  saslMechanism?: "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512";
  username?: string;
  password?: string;
  tlsSkipVerify?: boolean;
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
