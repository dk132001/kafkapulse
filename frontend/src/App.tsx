import { useEffect, useMemo, useRef, useState } from "react";
import { AnimatePresence, motion } from "motion/react";
import {
  ChevronDown,
  ChevronRight,
  Command,
  Play,
  Plus,
  Radio,
  RefreshCw,
  RotateCcw,
  Search,
  Send,
  Square,
  Trash2,
  X,
} from "lucide-react";
import { api } from "./api";
import { LiveTopology } from "./components/LiveTopology";
import { AnimatedNumber, PartitionMatrix } from "./components/MotionPrimitives";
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

type Tab = "overview" | "topics" | "consumers" | "ecosystem" | "ai";
type MsgFormat = "json" | "raw" | "hex";

function formatPayload(value: string, mode: MsgFormat): string {
  if (mode === "raw") return value;
  if (mode === "hex") {
    const bytes = new TextEncoder().encode(value);
    const lines: string[] = [];
    for (let i = 0; i < bytes.length; i += 16) {
      const chunk = bytes.slice(i, i + 16);
      const hex = Array.from(chunk)
        .map((b) => b.toString(16).padStart(2, "0"))
        .join(" ")
        .padEnd(47, " ");
      const ascii = Array.from(chunk)
        .map((b) => (b >= 32 && b <= 126 ? String.fromCharCode(b) : "."))
        .join("");
      lines.push(`${i.toString(16).padStart(4, "0")}  ${hex}  |${ascii}|`);
    }
    return lines.join("\n") || "(empty payload)";
  }
  try {
    return JSON.stringify(JSON.parse(value), null, 2);
  } catch {
    return value;
  }
}

export default function App() {
  const [tab, setTab] = useState<Tab>("overview");
  const [overview, setOverview] = useState<ClusterOverview | null>(null);
  const [clusters, setClusters] = useState<ClusterProfile[]>([]);
  const [topics, setTopics] = useState<TopicSummary[]>([]);
  const [groups, setGroups] = useState<ConsumerGroupSummary[]>([]);
  const [acls, setAcls] = useState<ACLSummary[]>([]);
  const [schemas, setSchemas] = useState<{ configured: boolean; subjects: string[] }>({
    configured: false,
    subjects: [],
  });
  const [selectedSchema, setSelectedSchema] = useState<string>("");
  const [schemaBody, setSchemaBody] = useState<Record<string, unknown> | null>(null);
  const [connectors, setConnectors] = useState<{
    configured: boolean;
    connectors: Record<string, unknown>;
  }>({ configured: false, connectors: {} });
  const [mcpInfo, setMcpInfo] = useState<{ readOnly: boolean; tools: MCPTool[] } | null>(null);

  const [selectedTopic, setSelectedTopic] = useState<string>("");
  const [topicDetail, setTopicDetail] = useState<TopicDetail | null>(null);
  const [messages, setMessages] = useState<MessageRecord[]>([]);
  const [msgFilter, setMsgFilter] = useState("");
  const [msgFormat, setMsgFormat] = useState<MsgFormat>("json");
  const [tailing, setTailing] = useState(false);
  const eventSourceRef = useRef<EventSource | null>(null);

  const [expandedGroup, setExpandedGroup] = useState<string | null>(null);
  const [resetTarget, setResetTarget] = useState<{ groupId: string; topic: string } | null>(null);
  const [resetMode, setResetMode] = useState<"earliest" | "latest" | "offset">("latest");
  const [resetOffset, setResetOffset] = useState(0);

  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [cmdOpen, setCmdOpen] = useState(false);
  const [cmdQuery, setCmdQuery] = useState("");

  // Cluster modal & diagnostics
  const [clusterModalOpen, setClusterModalOpen] = useState(false);
  const [newClusterName, setNewClusterName] = useState("staging-kafka");
  const [newClusterBrokers, setNewClusterBrokers] = useState("localhost:9092");
  const [newClusterProto, setNewClusterProto] = useState<"PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL">("PLAINTEXT");
  const [newClusterMech, setNewClusterMech] = useState<"PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512">("PLAIN");
  const [newClusterUser, setNewClusterUser] = useState("");
  const [newClusterPass, setNewClusterPass] = useState("");
  const [newClusterSR, setNewClusterSR] = useState("");
  const [newClusterConnect, setNewClusterConnect] = useState("");
  const [diagResults, setDiagResults] = useState<DiagnosticResult[]>([]);

  // Produce modal
  const [produceOpen, setProduceOpen] = useState(false);
  const [prodKey, setProdKey] = useState("");
  const [prodValue, setProdValue] = useState('{"event":"order.created","status":"ok"}');
  const [prodHeaders, setProdHeaders] = useState('{"source":"kafkapulse"}');
  const [prodCount, setProdCount] = useState(1);

  // Create topic modal
  const [createTopicOpen, setCreateTopicOpen] = useState(false);
  const [newTopicName, setNewTopicName] = useState("");
  const [newTopicParts, setNewTopicParts] = useState(3);

  // AI Copilot
  const [aiQuestion, setAiQuestion] = useState(
    "Summarize cluster health, consumer lag risks, and any anomalies."
  );
  const [aiTopic, setAiTopic] = useState("");
  const [aiLoading, setAiLoading] = useState(false);
  const [aiResponse, setAiResponse] = useState<InsightResponse | null>(null);

  const refreshAll = async () => {
    setLoading(true);
    setError(null);
    try {
      const [ov, cl, tp, cg, aclRes, srRes, connRes, mcp] = await Promise.all([
        api.overview(),
        api.listClusters().catch(() => [] as ClusterProfile[]),
        api.listTopics(false),
        api.consumerGroups().catch(() => [] as ConsumerGroupSummary[]),
        api.listACLs().catch(() => [] as ACLSummary[]),
        api.listSchemas().catch(() => ({ configured: false, subjects: [] as string[] })),
        api.listConnectors().catch(() => ({ configured: false, connectors: {} })),
        api.mcpTools().catch(() => null),
      ]);
      setOverview(ov);
      setClusters(cl);
      setTopics(tp);
      setGroups(cg);
      setAcls(aclRes);
      setSchemas(srRes);
      setConnectors(connRes);
      setMcpInfo(mcp);
      if (!selectedTopic && tp.length > 0) {
        setSelectedTopic(tp[0].name);
      }
    } catch (e) {
      setError(
        e instanceof Error
          ? e.message
          : "Backend unreachable on :8080. Start Docker Compose or the Go server."
      );
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    void refreshAll();
  }, []);

  useEffect(() => {
    const onKeyDown = (e: KeyboardEvent) => {
      if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === "k") {
        e.preventDefault();
        setCmdOpen((prev) => !prev);
      }
      if (e.key === "Escape") {
        setCmdOpen(false);
        setProduceOpen(false);
        setCreateTopicOpen(false);
        setClusterModalOpen(false);
        setResetTarget(null);
      }
    };
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, []);

  useEffect(() => {
    if (!selectedTopic) return;
    stopTail();
    void (async () => {
      try {
        const [detail, msgs] = await Promise.all([
          api.describeTopic(selectedTopic),
          api.browseMessages(selectedTopic, 50),
        ]);
        setTopicDetail(detail);
        setMessages(msgs);
      } catch (e) {
        setError(e instanceof Error ? e.message : "Failed to load topic");
      }
    })();
  }, [selectedTopic]);

  const stopTail = () => {
    if (eventSourceRef.current) {
      eventSourceRef.current.close();
      eventSourceRef.current = null;
    }
    setTailing(false);
  };

  const toggleTail = () => {
    if (tailing) {
      stopTail();
      return;
    }
    if (!selectedTopic) return;
    const es = new EventSource(
      `/api/topics/${encodeURIComponent(selectedTopic)}/tail`
    );
    es.onmessage = (evt) => {
      try {
        const rec = JSON.parse(evt.data) as MessageRecord;
        setMessages((prev) => [rec, ...prev].slice(0, 200));
      } catch {
        // ignore malformed event
      }
    };
    es.onerror = () => stopTail();
    eventSourceRef.current = es;
    setTailing(true);
  };

  const filteredMessages = useMemo(() => {
    if (!msgFilter.trim()) return messages;
    const q = msgFilter.toLowerCase();
    return messages.filter(
      (m) =>
        m.key.toLowerCase().includes(q) ||
        m.value.toLowerCase().includes(q) ||
        String(m.partition) === q ||
        String(m.offset) === q
    );
  }, [messages, msgFilter]);

  const handleProduce = async () => {
    if (!selectedTopic) return;
    try {
      let parsedHeaders: Record<string, string> | undefined;
      if (prodHeaders.trim()) {
        parsedHeaders = JSON.parse(prodHeaders) as Record<string, string>;
      }
      const res = await api.produceMessage(
        selectedTopic,
        prodKey,
        prodValue,
        parsedHeaders,
        prodCount
      );
      const added = Array.isArray(res) ? res : [res];
      setMessages((prev) => [...added, ...prev].slice(0, 200));
      setProduceOpen(false);
      setProdKey("");
    } catch (e) {
      setError(e instanceof Error ? e.message : "Produce failed");
    }
  };

  const handleCreateTopic = async () => {
    if (!newTopicName.trim()) return;
    try {
      await api.createTopic(newTopicName.trim(), newTopicParts, 1);
      setCreateTopicOpen(false);
      setNewTopicName("");
      await refreshAll();
      setSelectedTopic(newTopicName.trim());
    } catch (e) {
      setError(e instanceof Error ? e.message : "Create topic failed");
    }
  };

  const handleDeleteTopic = async (name: string) => {
    if (!window.confirm(`Delete topic "${name}"? This cannot be undone.`)) return;
    try {
      await api.deleteTopic(name);
      if (selectedTopic === name) setSelectedTopic("");
      await refreshAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : "Delete topic failed");
    }
  };

  const handleResetOffsets = async () => {
    if (!resetTarget) return;
    try {
      await api.resetGroupOffsets(
        resetTarget.groupId,
        resetTarget.topic,
        resetMode,
        resetOffset
      );
      setResetTarget(null);
      await refreshAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : "Offset reset failed");
    }
  };

  const handleDeleteGroup = async (groupId: string) => {
    if (!window.confirm(`Delete consumer group "${groupId}"?`)) return;
    try {
      await api.deleteGroup(groupId);
      await refreshAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : "Delete group failed");
    }
  };

  const handleTestBrokers = async () => {
    const brokers = newClusterBrokers
      .split(",")
      .map((b) => b.trim())
      .filter(Boolean);
    try {
      const res = await api.diagnostics(brokers);
      setDiagResults(res);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Diagnostics failed");
    }
  };

  const handleSwitchOrAddCluster = async () => {
    const brokers = newClusterBrokers
      .split(",")
      .map((b) => b.trim())
      .filter(Boolean);
    try {
      await api.switchCluster({
        id: "",
        name: newClusterName.trim() || "custom-cluster",
        brokers,
        security: {
          protocol: newClusterProto,
          saslMechanism: newClusterMech,
          username: newClusterUser.trim() || undefined,
          password: newClusterPass || undefined,
        },
        schemaRegistryUrl: newClusterSR.trim() || undefined,
        kafkaConnectUrl: newClusterConnect.trim() || undefined,
      });
      setClusterModalOpen(false);
      setSelectedTopic("");
      await refreshAll();
    } catch (e) {
      setError(e instanceof Error ? e.message : "Cluster switch failed");
    }
  };

  const handleSelectSchema = async (subject: string) => {
    setSelectedSchema(subject);
    try {
      const data = await api.getSchema(subject);
      setSchemaBody(data);
    } catch (e) {
      setError(e instanceof Error ? e.message : "Failed to load schema");
    }
  };

  const handleAskAI = async () => {
    if (!aiQuestion.trim()) return;
    setAiLoading(true);
    try {
      const res = await api.askAI(aiQuestion, aiTopic || undefined);
      setAiResponse(res);
    } catch (e) {
      setError(e instanceof Error ? e.message : "AI analysis failed");
    } finally {
      setAiLoading(false);
    }
  };

  const cmdMatches = useMemo(() => {
    const q = cmdQuery.toLowerCase();
    return topics.filter((t) => t.name.toLowerCase().includes(q)).slice(0, 8);
  }, [topics, cmdQuery]);

  const navItems: { id: Tab; label: string; count?: number }[] = [
    { id: "overview", label: "Overview" },
    { id: "topics", label: "Topics", count: topics.length },
    { id: "consumers", label: "Consumer groups", count: groups.length },
    { id: "ecosystem", label: "Schemas & ACLs" },
    { id: "ai", label: "AI & MCP" },
  ];

  return (
    <div className="flex min-h-screen flex-col bg-[var(--color-paper)] text-[var(--color-ink)]">
      {/* Top Instrument Bar */}
      <header className="sticky top-0 z-20 border-b border-[var(--color-rule)] bg-[var(--color-paper-2)]">
        <div className="mx-auto flex h-14 max-w-[1440px] items-center justify-between gap-4 px-5">
          <div className="flex items-center gap-6">
            <span className="text-[16px] font-medium tracking-tight text-[var(--color-ink)]">
              KafkaPulse
            </span>

            <nav className="flex items-center gap-1" aria-label="Primary">
              {navItems.map((item) => {
                const active = tab === item.id;
                return (
                  <button
                    key={item.id}
                    onClick={() => setTab(item.id)}
                    className={`relative flex h-14 items-center gap-2 px-3 text-[14px] font-medium transition-colors ${
                      active
                        ? "text-[var(--color-ink)]"
                        : "text-[var(--color-muted)] hover:text-[var(--color-ink-2)]"
                    }`}
                  >
                    <span>{item.label}</span>
                    {item.count !== undefined && (
                      <span className="font-measured rounded-[var(--radius-chip)] bg-[var(--color-paper-3)] px-1.5 py-0.5 text-[11px] text-[var(--color-cool)]">
                        {item.count}
                      </span>
                    )}
                    {active && (
                      <motion.span
                        layoutId="tab-underline"
                        transition={{ duration: 0.18, ease: "easeOut" }}
                        className="absolute inset-x-2 bottom-0 h-0.5 bg-[var(--color-accent)]"
                      />
                    )}
                  </button>
                );
              })}
            </nav>
          </div>

          <div className="flex items-center gap-2.5">
            <button
              onClick={() => setCmdOpen(true)}
              className="btn-secondary flex h-9 items-center gap-2 px-3 text-[13px] text-[var(--color-muted)]"
            >
              <Search className="h-3.5 w-3.5" />
              <span className="hidden sm:inline">Jump to topic</span>
              <kbd className="font-measured inline-flex items-center gap-0.5 rounded-[var(--radius-chip)] bg-[var(--color-paper-3)] px-1.5 py-0.5 text-[11px] text-[var(--color-ink-2)]">
                <Command className="h-2.5 w-2.5" />K
              </kbd>
            </button>

            <button
              onClick={() => {
                setDiagResults([]);
                setClusterModalOpen(true);
              }}
              className="btn-secondary font-measured hidden h-9 items-center px-3 text-[12px] text-[var(--color-cool)] md:inline-flex"
              title="Switch cluster or run broker network diagnostics"
            >
              {overview?.clusterName || "local-kraft"}
            </button>

            <button
              onClick={() => void refreshAll()}
              className="btn-secondary flex h-9 w-9 items-center justify-center"
              title="Refresh telemetry"
              aria-label="Refresh telemetry"
            >
              <RefreshCw
                className={`h-3.5 w-3.5 ${loading ? "animate-spin text-[var(--color-accent)]" : ""}`}
              />
            </button>
          </div>
        </div>
      </header>

      {/* Error Strip */}
      <AnimatePresence>
        {error && (
          <motion.div
            initial={{ opacity: 0, y: -8 }}
            animate={{ opacity: 1, y: 0 }}
            exit={{ opacity: 0, y: -8 }}
            className="border-b border-[var(--color-bad)] bg-[var(--color-bad-soft)] px-5 py-2.5 text-[13px] text-[var(--color-bad)]"
          >
            <div className="mx-auto flex max-w-[1440px] items-center justify-between gap-4">
              <span>{error}</span>
              <button onClick={() => setError(null)} aria-label="Dismiss error">
                <X className="h-4 w-4" />
              </button>
            </div>
          </motion.div>
        )}
      </AnimatePresence>

      {/* Workspace Container */}
      <main className="mx-auto w-full max-w-[1440px] flex-1 px-5 py-6">
        <AnimatePresence mode="wait">
          {tab === "overview" && (
            <motion.div
              key="overview"
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
              transition={{ duration: 0.16 }}
              className="space-y-6"
            >
              <div className="flex flex-wrap items-end justify-between gap-4">
                <div>
                  <h1 className="text-[24px] font-medium text-[var(--color-ink)]">
                    Cluster telemetry
                  </h1>
                  <p className="text-[14px] text-[var(--color-muted)]">
                    Direct protocol readings from franz-go and registered MCP instruments
                  </p>
                </div>
                <div className="flex items-center gap-2">
                  <button
                    onClick={() => {
                      setDiagResults([]);
                      setClusterModalOpen(true);
                    }}
                    className="btn-secondary flex h-9 items-center px-3.5 text-[13px]"
                  >
                    Clusters &amp; diagnostics
                  </button>
                  <button
                    onClick={() => {
                      setTab("ai");
                      void handleAskAI();
                    }}
                    className="btn-primary flex h-9 items-center gap-2 px-4 text-[13px]"
                  >
                    <Play className="h-3.5 w-3.5" />
                    Run health check
                  </button>
                </div>
              </div>

              <div className="surface-panel grid grid-cols-1 divide-y divide-[var(--color-rule)] sm:grid-cols-2 sm:divide-x sm:divide-y-0 lg:grid-cols-4">
                <ReadingCell
                  label="Brokers online"
                  value={overview?.brokers?.length ?? 0}
                  unit={`Controller ${overview?.controllerId ?? "-"}`}
                />
                <ReadingCell
                  label="User topics"
                  value={overview?.topicCount ?? 0}
                  unit={`${overview?.partitionCount ?? 0} partitions`}
                />
                <ReadingCell
                  label="Total consumer lag"
                  value={overview?.totalConsumerLag ?? 0}
                  unit={`${overview?.consumerGroupCount ?? 0} consumer groups`}
                  deviation={(overview?.totalConsumerLag ?? 0) > 1000}
                />
                <ReadingCell
                  label="Under-replicated partitions"
                  value={overview?.underReplicatedCount ?? 0}
                  unit={
                    (overview?.underReplicatedCount ?? 0) === 0
                      ? "All ISRs synchronized"
                      : "Replication lag detected"
                  }
                  deviation={(overview?.underReplicatedCount ?? 0) > 0}
                />
              </div>

              <LiveTopology
                overview={overview}
                topics={topics}
                groups={groups}
                onSelectNode={(target) => setTab(target)}
              />

              <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
                <section className="surface-panel overflow-hidden">
                  <div className="border-b border-[var(--color-rule)] px-4 py-3">
                    <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
                      Broker inventory
                    </h2>
                  </div>
                  {overview?.brokers?.length ? (
                    <table className="w-full text-left text-[13px]">
                      <thead className="border-b border-[var(--color-rule)] bg-[var(--color-paper-3)] text-[var(--color-muted)]">
                        <tr>
                          <th className="px-4 py-2 font-medium">Node</th>
                          <th className="px-4 py-2 font-medium">Endpoint</th>
                          <th className="px-4 py-2 font-medium">Role</th>
                        </tr>
                      </thead>
                      <tbody className="divide-y divide-[var(--color-rule)]">
                        {overview.brokers.map((b) => (
                          <tr key={b.nodeId}>
                            <td className="font-measured px-4 py-2.5 text-[var(--color-cool)]">
                              #{b.nodeId}
                            </td>
                            <td className="font-measured px-4 py-2.5 text-[var(--color-ink)]">
                              {b.host}:{b.port}
                            </td>
                            <td className="px-4 py-2.5">
                              {b.nodeId === overview.controllerId ? (
                                <span className="rounded-[var(--radius-chip)] bg-[var(--color-ok-soft)] px-2 py-0.5 text-[12px] text-[var(--color-ok)]">
                                  Controller
                                </span>
                              ) : (
                                <span className="text-[var(--color-muted)]">Broker</span>
                              )}
                            </td>
                          </tr>
                        ))}
                      </tbody>
                    </table>
                  ) : (
                    <div className="p-4 text-[13px] text-[var(--color-muted)]">
                      No brokers connected. Start Kafka and the Go backend with{" "}
                      <code className="font-measured rounded bg-[var(--color-paper-3)] px-1.5 py-0.5 text-[var(--color-cool)]">
                        docker compose up --build -d
                      </code>
                      .
                    </div>
                  )}
                </section>

                <section className="surface-panel overflow-hidden">
                  <div className="border-b border-[var(--color-rule)] px-4 py-3">
                    <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
                      MCP &amp; safety configuration
                    </h2>
                  </div>
                  <div className="divide-y divide-[var(--color-rule)] text-[13px]">
                    <div className="flex items-center justify-between px-4 py-2.5">
                      <span className="text-[var(--color-muted)]">MCP endpoint</span>
                      <code className="font-measured text-[var(--color-cool)]">POST /mcp</code>
                    </div>
                    <div className="flex items-center justify-between px-4 py-2.5">
                      <span className="text-[var(--color-muted)]">Write protection</span>
                      <span className="text-[var(--color-ok)]">
                        {mcpInfo?.readOnly !== false ? "Read-only enforced" : "Write enabled"}
                      </span>
                    </div>
                    <div className="flex items-center justify-between px-4 py-2.5">
                      <span className="text-[var(--color-muted)]">Registered tools</span>
                      <span className="font-measured text-[var(--color-cool)]">
                        {mcpInfo?.tools.length ?? 0}
                      </span>
                    </div>
                  </div>
                </section>
              </div>
            </motion.div>
          )}

          {tab === "topics" && (
            <motion.div
              key="topics"
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
              transition={{ duration: 0.16 }}
              className="grid h-[calc(100vh-8.5rem)] grid-cols-1 gap-5 lg:grid-cols-[280px_minmax(0,1fr)]"
            >
              {/* Topic Rail */}
              <section className="surface-panel flex flex-col overflow-hidden">
                <div className="flex items-center justify-between border-b border-[var(--color-rule)] px-4 py-3">
                  <span className="text-[14px] font-medium text-[var(--color-ink)]">
                    Topics
                  </span>
                  <button
                    onClick={() => setCreateTopicOpen(true)}
                    className="btn-secondary flex h-8 items-center gap-1 px-2.5 text-[12px]"
                  >
                    <Plus className="h-3.5 w-3.5" /> New
                  </button>
                </div>
                <div className="flex-1 divide-y divide-[var(--color-rule)] overflow-y-auto">
                  {topics.map((t) => {
                    const selected = selectedTopic === t.name;
                    return (
                      <button
                        key={t.name}
                        onClick={() => setSelectedTopic(t.name)}
                        className={`flex w-full items-center justify-between px-4 py-2.5 text-left transition-colors ${
                          selected
                            ? "border-l-2 border-l-[var(--color-accent)] bg-[var(--color-paper-3)]"
                            : "hover:bg-[var(--color-paper-3)]"
                        }`}
                      >
                        <span className="font-measured truncate text-[13px] text-[var(--color-ink)]">
                          {t.name}
                        </span>
                        <span className="font-measured ml-2 shrink-0 text-[12px] text-[var(--color-cool)]">
                          {t.partitions}p
                        </span>
                      </button>
                    );
                  })}
                  {topics.length === 0 && (
                    <div className="p-4 text-[13px] text-[var(--color-muted)]">
                      No topics found.
                    </div>
                  )}
                </div>
              </section>

              {/* Message Stream */}
              <section className="surface-panel flex flex-col overflow-hidden">
                {selectedTopic ? (
                  <>
                    <div className="flex flex-wrap items-center justify-between gap-3 border-b border-[var(--color-rule)] px-4 py-3">
                      <div>
                        <h2 className="font-measured text-[15px] font-medium text-[var(--color-ink)]">
                          {selectedTopic}
                        </h2>
                        <p className="text-[12px] text-[var(--color-muted)]">
                          {topicDetail?.partitions.length ?? 0} partitions, {messages.length} loaded records
                        </p>
                      </div>
                      <div className="flex flex-wrap items-center gap-2">
                        <div className="flex overflow-hidden rounded-[var(--radius-control)] border border-[var(--color-rule-2)] bg-[var(--color-paper-3)] text-[12px]">
                          {(["json", "raw", "hex"] as MsgFormat[]).map((fmt) => (
                            <button
                              key={fmt}
                              onClick={() => setMsgFormat(fmt)}
                              className={`px-2.5 py-1.5 font-medium uppercase transition-colors ${
                                msgFormat === fmt
                                  ? "bg-[var(--color-paper-2)] text-[var(--color-cool)]"
                                  : "text-[var(--color-muted)] hover:text-[var(--color-ink)]"
                              }`}
                            >
                              {fmt}
                            </button>
                          ))}
                        </div>
                        <div className="relative">
                          <Search className="absolute left-2.5 top-2.5 h-3.5 w-3.5 text-[var(--color-muted)]" />
                          <input
                            value={msgFilter}
                            onChange={(e) => setMsgFilter(e.target.value)}
                            placeholder="Filter key, value, offset"
                            className="surface-well h-9 pl-8 pr-3 text-[13px] text-[var(--color-ink)] placeholder:text-[var(--color-muted)]"
                          />
                        </div>
                        <button
                          onClick={toggleTail}
                          className="btn-secondary flex h-9 items-center gap-1.5 px-3 text-[13px]"
                          style={
                            tailing
                              ? {
                                  borderColor: "var(--color-ok)",
                                  backgroundColor: "var(--color-ok-soft)",
                                  color: "var(--color-ok)",
                                }
                              : undefined
                          }
                        >
                          {tailing ? (
                            <>
                              <Square className="h-3 w-3" /> Stop tail
                            </>
                          ) : (
                            <>
                              <Radio className="h-3.5 w-3.5" /> Live tail
                            </>
                          )}
                        </button>
                        <button
                          onClick={() => setProduceOpen(true)}
                          className="btn-primary flex h-9 items-center gap-1.5 px-3.5 text-[13px]"
                        >
                          <Send className="h-3.5 w-3.5" /> Produce
                        </button>
                        <button
                          onClick={() => void handleDeleteTopic(selectedTopic)}
                          className="btn-secondary flex h-9 w-9 items-center justify-center text-[var(--color-bad)]"
                          title="Delete topic"
                          aria-label="Delete topic"
                        >
                          <Trash2 className="h-3.5 w-3.5" />
                        </button>
                      </div>
                    </div>

                    {topicDetail && <PartitionMatrix partitions={topicDetail.partitions} />}

                    <div className="flex-1 divide-y divide-[var(--color-rule)] overflow-y-auto bg-[var(--color-paper-3)]">
                      {filteredMessages.map((m, idx) => (
                        <div
                          key={`${m.partition}-${m.offset}-${idx}`}
                          className="px-4 py-3 hover:bg-[var(--color-paper-2)]"
                        >
                          <div className="mb-1.5 flex flex-wrap items-center gap-2 text-[12px]">
                            <span className="font-measured rounded-[var(--radius-chip)] border border-[var(--color-rule)] bg-[var(--color-paper-2)] px-2 py-0.5 text-[var(--color-cool)]">
                              P{m.partition} Offset {m.offset}
                            </span>
                            {m.key && (
                              <span className="font-measured text-[var(--color-accent)]">
                                key={m.key}
                              </span>
                            )}
                            {m.headers &&
                              Object.entries(m.headers).map(([hk, hv]) => (
                                <span
                                  key={hk}
                                  className="font-measured rounded-[var(--radius-chip)] bg-[var(--color-paper-2)] px-1.5 py-0.5 text-[11px] text-[var(--color-muted)]"
                                >
                                  {hk}={hv}
                                </span>
                              ))}
                            <span className="font-measured ml-auto text-[var(--color-muted)]">
                              {new Date(m.timestamp).toLocaleTimeString()}
                            </span>
                          </div>
                          <pre className="font-measured overflow-x-auto whitespace-pre-wrap break-all text-[13px] text-[var(--color-ink-2)]">
                            {formatPayload(m.value, msgFormat)}
                          </pre>
                        </div>
                      ))}
                      {filteredMessages.length === 0 && (
                        <div className="p-10 text-center text-[13px] text-[var(--color-muted)]">
                          No messages in view. Use Produce or Live tail to inspect events.
                        </div>
                      )}
                    </div>
                  </>
                ) : (
                  <div className="flex flex-1 items-center justify-center text-[13px] text-[var(--color-muted)]">
                    Select a topic from the list to inspect partitions and messages.
                  </div>
                )}
              </section>
            </motion.div>
          )}

          {tab === "consumers" && (
            <motion.div
              key="consumers"
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
              transition={{ duration: 0.16 }}
              className="space-y-4"
            >
              <div>
                <h1 className="text-[24px] font-medium text-[var(--color-ink)]">
                  Consumer groups
                </h1>
                <p className="text-[14px] text-[var(--color-muted)]">
                  Expand a group to inspect per-partition lag or reset offsets
                </p>
              </div>

              <section className="surface-panel overflow-hidden">
                {groups.length > 0 ? (
                  <div className="divide-y divide-[var(--color-rule)]">
                    {groups.map((g) => {
                      const isExpanded = expandedGroup === g.groupId;
                      const groupTopics = Array.from(
                        new Set(g.offsets.map((o) => o.topic))
                      );
                      return (
                        <div key={g.groupId}>
                          <div className="flex flex-wrap items-center justify-between gap-3 px-4 py-3 hover:bg-[var(--color-paper-3)]">
                            <button
                              onClick={() =>
                                setExpandedGroup(isExpanded ? null : g.groupId)
                              }
                              className="flex items-center gap-2 text-left"
                            >
                              {isExpanded ? (
                                <ChevronDown className="h-4 w-4 text-[var(--color-muted)]" />
                              ) : (
                                <ChevronRight className="h-4 w-4 text-[var(--color-muted)]" />
                              )}
                              <span className="font-measured text-[14px] text-[var(--color-ink)]">
                                {g.groupId}
                              </span>
                            </button>

                            <div className="flex flex-wrap items-center gap-3 text-[13px]">
                              <span className="text-[var(--color-muted)]">{g.state}</span>
                              <span className="font-measured text-[var(--color-cool)]">
                                {g.members} members
                              </span>
                              <span
                                className="font-measured rounded-[var(--radius-chip)] px-2 py-0.5 text-[12px]"
                                style={{
                                  backgroundColor:
                                    g.totalLag > 0
                                      ? "var(--color-accent-soft)"
                                      : "var(--color-ok-soft)",
                                  color:
                                    g.totalLag > 0
                                      ? "var(--color-accent)"
                                      : "var(--color-ok)",
                                }}
                              >
                                {g.totalLag} lag
                              </span>
                              {groupTopics.length > 0 && (
                                <button
                                  onClick={() =>
                                    setResetTarget({
                                      groupId: g.groupId,
                                      topic: groupTopics[0],
                                    })
                                  }
                                  className="btn-secondary flex h-8 items-center gap-1 px-2.5 text-[12px]"
                                >
                                  <RotateCcw className="h-3 w-3" /> Reset offsets
                                </button>
                              )}
                              <button
                                onClick={() => void handleDeleteGroup(g.groupId)}
                                className="btn-secondary flex h-8 w-8 items-center justify-center text-[var(--color-bad)]"
                                title="Delete consumer group"
                                aria-label="Delete consumer group"
                              >
                                <Trash2 className="h-3.5 w-3.5" />
                              </button>
                            </div>
                          </div>

                          {isExpanded && g.offsets.length > 0 && (
                            <div className="border-t border-[var(--color-rule)] bg-[var(--color-paper-3)] px-8 py-3">
                              <table className="w-full text-left text-[12px]">
                                <thead className="text-[var(--color-muted)]">
                                  <tr>
                                    <th className="py-1.5 font-medium">Topic</th>
                                    <th className="py-1.5 font-medium">Partition</th>
                                    <th className="py-1.5 font-medium">Current</th>
                                    <th className="py-1.5 font-medium">Log end</th>
                                    <th className="py-1.5 font-medium text-right">Lag</th>
                                  </tr>
                                </thead>
                                <tbody className="divide-y divide-[var(--color-rule)] font-measured">
                                  {g.offsets.map((o) => (
                                    <tr key={`${o.topic}-${o.partition}`}>
                                      <td className="py-1.5 text-[var(--color-ink)]">
                                        {o.topic}
                                      </td>
                                      <td className="py-1.5 text-[var(--color-cool)]">
                                        P{o.partition}
                                      </td>
                                      <td className="py-1.5 text-[var(--color-ink-2)]">
                                        {o.currentOffset}
                                      </td>
                                      <td className="py-1.5 text-[var(--color-ink-2)]">
                                        {o.logEndOffset}
                                      </td>
                                      <td
                                        className="py-1.5 text-right"
                                        style={{
                                          color:
                                            o.lag > 0
                                              ? "var(--color-accent)"
                                              : "var(--color-ok)",
                                        }}
                                      >
                                        {o.lag}
                                      </td>
                                    </tr>
                                  ))}
                                </tbody>
                              </table>
                            </div>
                          )}
                        </div>
                      );
                    })}
                  </div>
                ) : (
                  <div className="p-6 text-[13px] text-[var(--color-muted)]">
                    No active consumer groups detected on this cluster.
                  </div>
                )}
              </section>
            </motion.div>
          )}

          {tab === "ecosystem" && (
            <motion.div
              key="ecosystem"
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
              transition={{ duration: 0.16 }}
              className="space-y-6"
            >
              <div>
                <h1 className="text-[24px] font-medium text-[var(--color-ink)]">
                  Schemas, Connect &amp; ACLs
                </h1>
                <p className="text-[14px] text-[var(--color-muted)]">
                  Inspect Schema Registry subjects, Kafka Connect tasks, and cluster ACLs
                </p>
              </div>

              <div className="grid grid-cols-1 gap-6 lg:grid-cols-2">
                {/* Schema Registry */}
                <section className="surface-panel overflow-hidden">
                  <div className="border-b border-[var(--color-rule)] px-4 py-3">
                    <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
                      Schema Registry
                    </h2>
                  </div>
                  {schemas.configured ? (
                    <div className="grid grid-cols-1 divide-y divide-[var(--color-rule)] sm:grid-cols-[200px_minmax(0,1fr)] sm:divide-x sm:divide-y-0">
                      <div className="divide-y divide-[var(--color-rule)]">
                        {schemas.subjects.map((subj) => (
                          <button
                            key={subj}
                            onClick={() => void handleSelectSchema(subj)}
                            className={`font-measured block w-full truncate px-3 py-2 text-left text-[12px] ${
                              selectedSchema === subj
                                ? "bg-[var(--color-paper-3)] text-[var(--color-accent)]"
                                : "text-[var(--color-ink)] hover:bg-[var(--color-paper-3)]"
                            }`}
                          >
                            {subj}
                          </button>
                        ))}
                        {schemas.subjects.length === 0 && (
                          <div className="p-3 text-[12px] text-[var(--color-muted)]">
                            No subjects registered
                          </div>
                        )}
                      </div>
                      <pre className="font-measured max-h-72 overflow-auto bg-[var(--color-paper-3)] p-3 text-[12px] text-[var(--color-ink-2)]">
                        {schemaBody
                          ? JSON.stringify(schemaBody, null, 2)
                          : "Select a subject to view its latest schema"}
                      </pre>
                    </div>
                  ) : (
                    <div className="p-4 text-[13px] text-[var(--color-muted)]">
                      Schema Registry URL not configured. Set{" "}
                      <code className="font-measured text-[var(--color-cool)]">
                        SCHEMA_REGISTRY_URL
                      </code>{" "}
                      or add it in Clusters &amp; diagnostics.
                    </div>
                  )}
                </section>

                {/* Kafka Connect */}
                <section className="surface-panel overflow-hidden">
                  <div className="border-b border-[var(--color-rule)] px-4 py-3">
                    <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
                      Kafka Connect
                    </h2>
                  </div>
                  {connectors.configured ? (
                    <div className="divide-y divide-[var(--color-rule)]">
                      {Object.keys(connectors.connectors || {}).map((name) => (
                        <div
                          key={name}
                          className="flex items-center justify-between px-4 py-2.5 text-[13px]"
                        >
                          <span className="font-measured text-[var(--color-ink)]">
                            {name}
                          </span>
                          <button
                            onClick={() => void api.restartConnector(name)}
                            className="btn-secondary h-8 px-2.5 text-[12px]"
                          >
                            Restart
                          </button>
                        </div>
                      ))}
                      {Object.keys(connectors.connectors || {}).length === 0 && (
                        <div className="p-4 text-[13px] text-[var(--color-muted)]">
                          No connectors deployed.
                        </div>
                      )}
                    </div>
                  ) : (
                    <div className="p-4 text-[13px] text-[var(--color-muted)]">
                      Kafka Connect URL not configured. Set{" "}
                      <code className="font-measured text-[var(--color-cool)]">
                        KAFKA_CONNECT_URL
                      </code>{" "}
                      or add it in Clusters &amp; diagnostics.
                    </div>
                  )}
                </section>
              </div>

              {/* ACLs */}
              <section className="surface-panel overflow-hidden">
                <div className="border-b border-[var(--color-rule)] px-4 py-3">
                  <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
                    Access Control Lists (ACLs)
                  </h2>
                </div>
                {acls.length > 0 ? (
                  <table className="w-full text-left text-[13px]">
                    <thead className="border-b border-[var(--color-rule)] bg-[var(--color-paper-3)] text-[var(--color-muted)]">
                      <tr>
                        <th className="px-4 py-2 font-medium">Resource</th>
                        <th className="px-4 py-2 font-medium">Principal</th>
                        <th className="px-4 py-2 font-medium">Operation</th>
                        <th className="px-4 py-2 font-medium">Permission</th>
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[var(--color-rule)] font-measured">
                      {acls.map((a, i) => (
                        <tr key={i}>
                          <td className="px-4 py-2 text-[var(--color-ink)]">
                            {a.resourceType}:{a.resourceName}
                          </td>
                          <td className="px-4 py-2 text-[var(--color-cool)]">
                            {a.principal}
                          </td>
                          <td className="px-4 py-2 text-[var(--color-ink-2)]">
                            {a.operation}
                          </td>
                          <td className="px-4 py-2 text-[var(--color-ok)]">
                            {a.permission}
                          </td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                ) : (
                  <div className="p-4 text-[13px] text-[var(--color-muted)]">
                    No ACL rules returned (authorizer may not be enabled on this broker).
                  </div>
                )}
              </section>
            </motion.div>
          )}

          {tab === "ai" && (
            <motion.div
              key="ai"
              initial={{ opacity: 0 }}
              animate={{ opacity: 1 }}
              exit={{ opacity: 0 }}
              transition={{ duration: 0.16 }}
              className="grid grid-cols-1 gap-6 lg:grid-cols-[minmax(0,1fr)_360px]"
            >
              <div className="space-y-4">
                <section className="surface-panel p-5">
                  <div className="mb-3 flex flex-wrap items-center justify-between gap-2">
                    <h2 className="text-[16px] font-medium text-[var(--color-ink)]">
                      Operator copilot
                    </h2>
                    <span className="rounded-[var(--radius-chip)] bg-[var(--color-ok-soft)] px-2.5 py-0.5 text-[12px] text-[var(--color-ok)]">
                      PII redaction enabled
                    </span>
                  </div>
                  <div className="space-y-3">
                    <textarea
                      rows={3}
                      value={aiQuestion}
                      onChange={(e) => setAiQuestion(e.target.value)}
                      className="surface-well w-full p-3 text-[14px] text-[var(--color-ink)] placeholder:text-[var(--color-muted)]"
                      placeholder="Ask about consumer lag, partition skew, or recent topic errors"
                    />
                    <div className="flex flex-wrap items-center gap-3">
                      <select
                        value={aiTopic}
                        onChange={(e) => setAiTopic(e.target.value)}
                        className="surface-well h-9 px-3 text-[13px] text-[var(--color-ink)]"
                      >
                        <option value="">All cluster telemetry</option>
                        {topics.map((t) => (
                          <option key={t.name} value={t.name}>
                            Topic: {t.name}
                          </option>
                        ))}
                      </select>
                      <button
                        onClick={() => void handleAskAI()}
                        disabled={aiLoading}
                        className="btn-primary flex h-9 items-center gap-2 px-4 text-[13px] disabled:opacity-50"
                      >
                        <Play className="h-3.5 w-3.5" />
                        {aiLoading ? "Analyzing..." : "Run analysis"}
                      </button>
                    </div>
                  </div>
                </section>

                {aiResponse && (
                  <section className="surface-panel p-5">
                    <div className="mb-3 flex flex-wrap items-center gap-3 border-b border-[var(--color-rule)] pb-2.5 text-[12px] text-[var(--color-muted)]">
                      <span className="font-measured text-[var(--color-cool)]">
                        {aiResponse.model}
                      </span>
                      <span>{aiResponse.provider}</span>
                      {aiResponse.fallbackUsed && (
                        <span className="rounded-[var(--radius-chip)] bg-[var(--color-accent-soft)] px-2 py-0.5 text-[var(--color-accent)]">
                          Offline heuristic analyzer
                        </span>
                      )}
                    </div>
                    <pre className="whitespace-pre-wrap font-sans text-[14px] leading-relaxed text-[var(--color-ink-2)]">
                      {aiResponse.answer}
                    </pre>
                  </section>
                )}
              </div>

              <aside className="surface-panel overflow-hidden">
                <div className="border-b border-[var(--color-rule)] px-4 py-3">
                  <h3 className="text-[15px] font-medium text-[var(--color-ink)]">
                    MCP tool registry
                  </h3>
                  <p className="mt-0.5 text-[12px] text-[var(--color-muted)]">
                    Endpoint{" "}
                    <code className="font-measured text-[var(--color-cool)]">
                      http://localhost:8080/mcp
                    </code>
                  </p>
                </div>
                <div className="divide-y divide-[var(--color-rule)]">
                  {mcpInfo?.tools.map((tool) => (
                    <div key={tool.name} className="px-4 py-3">
                      <div className="font-measured text-[13px] text-[var(--color-cool)]">
                        {tool.name}
                      </div>
                      <div className="mt-1 text-[12px] text-[var(--color-muted)]">
                        {tool.description}
                      </div>
                    </div>
                  ))}
                  {(!mcpInfo || mcpInfo.tools.length === 0) && (
                    <div className="p-4 text-[13px] text-[var(--color-muted)]">
                      Connect backend on :8080 to inspect registered MCP tools.
                    </div>
                  )}
                </div>
              </aside>
            </motion.div>
          )}
        </AnimatePresence>
      </main>

      {/* Command Palette */}
      <AnimatePresence>
        {cmdOpen && (
          <div className="fixed inset-0 z-50 flex items-start justify-center bg-black/60 pt-24">
            <motion.div
              initial={{ opacity: 0, y: -8 }}
              animate={{ opacity: 1, y: 0 }}
              exit={{ opacity: 0, y: -8 }}
              transition={{ duration: 0.14 }}
              className="surface-panel w-full max-w-lg overflow-hidden"
            >
              <div className="flex items-center border-b border-[var(--color-rule)] px-4 py-3">
                <Search className="mr-2.5 h-4 w-4 text-[var(--color-muted)]" />
                <input
                  autoFocus
                  value={cmdQuery}
                  onChange={(e) => setCmdQuery(e.target.value)}
                  placeholder="Jump to topic"
                  className="w-full bg-transparent text-[14px] text-[var(--color-ink)] placeholder:text-[var(--color-muted)] focus:outline-none"
                />
                <button onClick={() => setCmdOpen(false)} aria-label="Close">
                  <X className="h-4 w-4 text-[var(--color-muted)]" />
                </button>
              </div>
              <div className="max-h-72 divide-y divide-[var(--color-rule)] overflow-y-auto">
                {cmdMatches.map((t) => (
                  <button
                    key={t.name}
                    onClick={() => {
                      setSelectedTopic(t.name);
                      setTab("topics");
                      setCmdOpen(false);
                    }}
                    className="flex w-full items-center justify-between px-4 py-2.5 text-left hover:bg-[var(--color-paper-3)]"
                  >
                    <span className="font-measured text-[13px] text-[var(--color-ink)]">
                      {t.name}
                    </span>
                    <span className="font-measured text-[12px] text-[var(--color-cool)]">
                      {t.partitions}p
                    </span>
                  </button>
                ))}
                {cmdMatches.length === 0 && (
                  <div className="p-4 text-center text-[13px] text-[var(--color-muted)]">
                    No matching topics
                  </div>
                )}
              </div>
            </motion.div>
          </div>
        )}
      </AnimatePresence>

      {/* Cluster Switcher & Diagnostics Modal */}
      <AnimatePresence>
        {clusterModalOpen && (
          <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4">
            <motion.div
              initial={{ opacity: 0, y: 6 }}
              animate={{ opacity: 1, y: 0 }}
              exit={{ opacity: 0, y: 6 }}
              transition={{ duration: 0.14 }}
              className="surface-panel w-full max-w-lg p-5"
            >
              <div className="mb-4 flex items-center justify-between">
                <h3 className="text-[15px] font-medium text-[var(--color-ink)]">
                  Cluster connections &amp; diagnostics
                </h3>
                <button onClick={() => setClusterModalOpen(false)} aria-label="Close">
                  <X className="h-4 w-4 text-[var(--color-muted)]" />
                </button>
              </div>

              {clusters.length > 0 && (
                <div className="mb-4 divide-y divide-[var(--color-rule)] rounded-[var(--radius-control)] border border-[var(--color-rule)] bg-[var(--color-paper-3)]">
                  {clusters.map((c) => (
                    <div
                      key={c.id}
                      className="flex items-center justify-between px-3 py-2 text-[12px]"
                    >
                      <div>
                        <div className="font-medium text-[var(--color-ink)]">
                          {c.name}
                        </div>
                        <div className="font-measured text-[var(--color-muted)]">
                          {c.brokers.join(", ")}
                        </div>
                      </div>
                      {c.active ? (
                        <span className="rounded-[var(--radius-chip)] bg-[var(--color-ok-soft)] px-2 py-0.5 text-[var(--color-ok)]">
                          Active
                        </span>
                      ) : (
                        <button
                          onClick={() => void api.switchCluster(c).then(() => refreshAll())}
                          className="btn-secondary h-7 px-2.5 text-[12px]"
                        >
                          Switch
                        </button>
                      )}
                    </div>
                  ))}
                </div>
              )}

              <div className="space-y-3 text-[13px]">
                <input
                  value={newClusterName}
                  onChange={(e) => setNewClusterName(e.target.value)}
                  placeholder="Cluster name"
                  className="surface-well h-9 w-full px-3"
                />
                <input
                  value={newClusterBrokers}
                  onChange={(e) => setNewClusterBrokers(e.target.value)}
                  placeholder="Bootstrap brokers (comma separated, e.g. localhost:9092)"
                  className="surface-well font-measured h-9 w-full px-3"
                />
                <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                  <select
                    value={newClusterProto}
                    onChange={(e) =>
                      setNewClusterProto(
                        e.target.value as "PLAINTEXT" | "SSL" | "SASL_PLAINTEXT" | "SASL_SSL"
                      )
                    }
                    className="surface-well h-9 px-3 text-[12px]"
                  >
                    <option value="PLAINTEXT">PLAINTEXT</option>
                    <option value="SSL">SSL / TLS</option>
                    <option value="SASL_PLAINTEXT">SASL_PLAINTEXT</option>
                    <option value="SASL_SSL">SASL_SSL</option>
                  </select>
                  {(newClusterProto === "SASL_PLAINTEXT" || newClusterProto === "SASL_SSL") && (
                    <select
                      value={newClusterMech}
                      onChange={(e) =>
                        setNewClusterMech(
                          e.target.value as "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"
                        )
                      }
                      className="surface-well h-9 px-3 text-[12px]"
                    >
                      <option value="PLAIN">PLAIN</option>
                      <option value="SCRAM-SHA-256">SCRAM-SHA-256</option>
                      <option value="SCRAM-SHA-512">SCRAM-SHA-512</option>
                    </select>
                  )}
                </div>
                {(newClusterProto === "SASL_PLAINTEXT" || newClusterProto === "SASL_SSL") && (
                  <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                    <input
                      value={newClusterUser}
                      onChange={(e) => setNewClusterUser(e.target.value)}
                      placeholder="SASL username / API key"
                      className="surface-well font-measured h-9 px-3 text-[12px]"
                    />
                    <input
                      type="password"
                      value={newClusterPass}
                      onChange={(e) => setNewClusterPass(e.target.value)}
                      placeholder="SASL password / API secret"
                      className="surface-well font-measured h-9 px-3 text-[12px]"
                    />
                  </div>
                )}
                <div className="grid grid-cols-1 gap-2 sm:grid-cols-2">
                  <input
                    value={newClusterSR}
                    onChange={(e) => setNewClusterSR(e.target.value)}
                    placeholder="Schema Registry URL (optional)"
                    className="surface-well font-measured h-9 w-full px-3 text-[12px]"
                  />
                  <input
                    value={newClusterConnect}
                    onChange={(e) => setNewClusterConnect(e.target.value)}
                    placeholder="Kafka Connect URL (optional)"
                    className="surface-well font-measured h-9 w-full px-3 text-[12px]"
                  />
                </div>

                {diagResults.length > 0 && (
                  <div className="divide-y divide-[var(--color-rule)] rounded-[var(--radius-control)] border border-[var(--color-rule)] bg-[var(--color-paper-3)] font-measured text-[12px]">
                    {diagResults.map((d) => (
                      <div
                        key={d.broker}
                        className="flex items-center justify-between px-3 py-2"
                      >
                        <span>{d.broker}</span>
                        <span
                          style={{
                            color: d.reachable
                              ? "var(--color-ok)"
                              : "var(--color-bad)",
                          }}
                        >
                          {d.reachable ? `Reachable (${d.latencyMs} ms)` : d.error}
                        </span>
                      </div>
                    ))}
                  </div>
                )}

                <div className="flex justify-end gap-2 pt-1">
                  <button
                    onClick={() => void handleTestBrokers()}
                    className="btn-secondary h-9 px-3"
                  >
                    Test TCP
                  </button>
                  <button
                    onClick={() => void handleSwitchOrAddCluster()}
                    className="btn-primary h-9 px-4"
                  >
                    Connect &amp; switch
                  </button>
                </div>
              </div>
            </motion.div>
          </div>
        )}
      </AnimatePresence>

      {/* Offset Reset Modal */}
      <AnimatePresence>
        {resetTarget && (
          <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4">
            <motion.div
              initial={{ opacity: 0, y: 6 }}
              animate={{ opacity: 1, y: 0 }}
              exit={{ opacity: 0, y: 6 }}
              transition={{ duration: 0.14 }}
              className="surface-panel w-full max-w-sm p-5"
            >
              <h3 className="mb-3 text-[15px] font-medium text-[var(--color-ink)]">
                Reset offsets for{" "}
                <span className="font-measured text-[var(--color-cool)]">
                  {resetTarget.groupId}
                </span>
              </h3>
              <div className="space-y-3 text-[13px]">
                <input
                  value={resetTarget.topic}
                  onChange={(e) =>
                    setResetTarget({ ...resetTarget, topic: e.target.value })
                  }
                  className="surface-well font-measured h-9 w-full px-3"
                />
                <select
                  value={resetMode}
                  onChange={(e) =>
                    setResetMode(e.target.value as "earliest" | "latest" | "offset")
                  }
                  className="surface-well h-9 w-full px-3"
                >
                  <option value="earliest">Earliest (beginning)</option>
                  <option value="latest">Latest (end)</option>
                  <option value="offset">Explicit offset</option>
                </select>
                {resetMode === "offset" && (
                  <input
                    type="number"
                    min={0}
                    value={resetOffset}
                    onChange={(e) => setResetOffset(Number(e.target.value))}
                    className="surface-well font-measured h-9 w-full px-3"
                  />
                )}
                <div className="flex justify-end gap-2">
                  <button
                    onClick={() => setResetTarget(null)}
                    className="btn-secondary h-9 px-3"
                  >
                    Cancel
                  </button>
                  <button
                    onClick={() => void handleResetOffsets()}
                    className="btn-primary h-9 px-4"
                  >
                    Commit reset
                  </button>
                </div>
              </div>
            </motion.div>
          </div>
        )}
      </AnimatePresence>

      {/* Produce Modal */}
      <AnimatePresence>
        {produceOpen && (
          <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4">
            <motion.div
              initial={{ opacity: 0, y: 6 }}
              animate={{ opacity: 1, y: 0 }}
              exit={{ opacity: 0, y: 6 }}
              transition={{ duration: 0.14 }}
              className="surface-panel w-full max-w-md p-5"
            >
              <h3 className="mb-3 text-[15px] font-medium text-[var(--color-ink)]">
                Produce to{" "}
                <span className="font-measured text-[var(--color-cool)]">
                  {selectedTopic}
                </span>
              </h3>
              <div className="space-y-3">
                <div className="grid grid-cols-[minmax(0,1fr)_90px] gap-2">
                  <input
                    value={prodKey}
                    onChange={(e) => setProdKey(e.target.value)}
                    placeholder="Key (optional)"
                    className="surface-well font-measured h-9 px-3 text-[13px]"
                  />
                  <input
                    type="number"
                    min={1}
                    max={50}
                    value={prodCount}
                    onChange={(e) => setProdCount(Number(e.target.value))}
                    title="Batch count (1-50)"
                    className="surface-well font-measured h-9 px-3 text-[13px]"
                  />
                </div>
                <textarea
                  rows={4}
                  value={prodValue}
                  onChange={(e) => setProdValue(e.target.value)}
                  className="surface-well font-measured w-full p-3 text-[13px]"
                />
                <input
                  value={prodHeaders}
                  onChange={(e) => setProdHeaders(e.target.value)}
                  placeholder='Headers JSON (optional, e.g. {"env":"dev"})'
                  className="surface-well font-measured h-9 w-full px-3 text-[12px]"
                />
                <div className="flex justify-end gap-2">
                  <button
                    onClick={() => setProduceOpen(false)}
                    className="btn-secondary h-9 px-3 text-[13px]"
                  >
                    Cancel
                  </button>
                  <button
                    onClick={() => void handleProduce()}
                    className="btn-primary h-9 px-4 text-[13px]"
                  >
                    Send {prodCount > 1 ? `${prodCount} events` : "event"}
                  </button>
                </div>
              </div>
            </motion.div>
          </div>
        )}
      </AnimatePresence>

      {/* Create Topic Modal */}
      <AnimatePresence>
        {createTopicOpen && (
          <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 p-4">
            <motion.div
              initial={{ opacity: 0, y: 6 }}
              animate={{ opacity: 1, y: 0 }}
              exit={{ opacity: 0, y: 6 }}
              transition={{ duration: 0.14 }}
              className="surface-panel w-full max-w-sm p-5"
            >
              <h3 className="mb-3 text-[15px] font-medium text-[var(--color-ink)]">
                Create topic
              </h3>
              <div className="space-y-3">
                <input
                  value={newTopicName}
                  onChange={(e) => setNewTopicName(e.target.value)}
                  placeholder="orders.events"
                  className="surface-well font-measured h-9 w-full px-3 text-[13px]"
                />
                <input
                  type="number"
                  min={1}
                  value={newTopicParts}
                  onChange={(e) => setNewTopicParts(Number(e.target.value))}
                  className="surface-well font-measured h-9 w-full px-3 text-[13px]"
                />
                <div className="flex justify-end gap-2">
                  <button
                    onClick={() => setCreateTopicOpen(false)}
                    className="btn-secondary h-9 px-3 text-[13px]"
                  >
                    Cancel
                  </button>
                  <button
                    onClick={() => void handleCreateTopic()}
                    className="btn-primary h-9 px-4 text-[13px]"
                  >
                    Create
                  </button>
                </div>
              </div>
            </motion.div>
          </div>
        )}
      </AnimatePresence>
    </div>
  );
}

function ReadingCell({
  label,
  value,
  unit,
  deviation,
}: {
  label: string;
  value: number;
  unit: string;
  deviation?: boolean;
}) {
  return (
    <div className="p-4">
      <div className="text-[13px] font-medium text-[var(--color-muted)]">
        {label}
      </div>
      <div
        className="mt-1.5 text-[28px] leading-tight"
        style={{ color: deviation ? "var(--color-accent)" : "var(--color-cool)" }}
      >
        <AnimatedNumber value={value} />
      </div>
      <div className="mt-1 text-[12px] text-[var(--color-muted)]">{unit}</div>
    </div>
  );
}
