import { motion } from "motion/react";
import type { ClusterOverview, ConsumerGroupSummary, TopicSummary } from "../types";

interface Props {
  overview: ClusterOverview | null;
  topics: TopicSummary[];
  groups: ConsumerGroupSummary[];
  onSelectNode?: (tab: "topics" | "consumers" | "ai") => void;
}

export function LiveTopology({ overview, topics, groups, onSelectNode }: Props) {
  const connected = overview?.connected ?? false;
  const hasLag = (overview?.totalConsumerLag ?? 0) > 0;
  const brokerCount = overview?.brokers?.length ?? 0;

  return (
    <section className="surface-panel p-5">
      <div className="mb-4 flex flex-wrap items-center justify-between gap-3 border-b border-[var(--color-rule)] pb-3">
        <div>
          <h2 className="text-[15px] font-medium text-[var(--color-ink)]">
            Stream schematic
          </h2>
          <p className="text-[13px] text-[var(--color-muted)]">
            Click any instrument node to inspect topics, consumer lag, or MCP tools
          </p>
        </div>
        <span
          className="rounded-[var(--radius-chip)] border px-2.5 py-1 text-[12px] font-medium"
          style={{
            borderColor: connected ? "var(--color-ok)" : "var(--color-accent)",
            backgroundColor: connected ? "var(--color-ok-soft)" : "var(--color-accent-soft)",
            color: connected ? "var(--color-ok)" : "var(--color-accent)",
          }}
        >
          {connected ? "Cluster reachable" : "Awaiting broker"}
        </span>
      </div>

      <div className="w-full overflow-x-auto">
        <svg
          viewBox="0 0 860 200"
          className="h-48 w-full min-w-[640px]"
          fill="none"
          xmlns="http://www.w3.org/2000/svg"
        >
          {/* Orthogonal hairline bus lines */}
          <path
            id="bus-in-top"
            d="M 185 56 L 265 56 L 295 100 L 345 100"
            stroke="var(--color-rule)"
            strokeWidth="1.5"
          />
          <path
            id="bus-in-bot"
            d="M 185 144 L 265 144 L 295 100 L 345 100"
            stroke="var(--color-rule)"
            strokeWidth="1.5"
          />
          <path
            id="bus-out-top"
            d="M 515 100 L 565 100 L 595 56 L 675 56"
            stroke="var(--color-rule)"
            strokeWidth="1.5"
          />
          <path
            id="bus-out-bot"
            d="M 515 100 L 565 100 L 595 144 L 675 144"
            stroke="var(--color-rule)"
            strokeWidth="1.5"
          />

          {/* Animated instrument signal dashes */}
          <motion.path
            d="M 185 56 L 265 56 L 295 100 L 345 100"
            stroke="var(--color-cool)"
            strokeWidth="1.5"
            strokeDasharray="6 14"
            animate={{ strokeDashoffset: [0, -40] }}
            transition={{ repeat: Infinity, duration: 1.8, ease: "linear" }}
          />
          <motion.path
            d="M 185 144 L 265 144 L 295 100 L 345 100"
            stroke="var(--color-cool)"
            strokeWidth="1.5"
            strokeDasharray="6 14"
            animate={{ strokeDashoffset: [0, -40] }}
            transition={{ repeat: Infinity, duration: 2.2, ease: "linear" }}
          />
          <motion.path
            d="M 515 100 L 565 100 L 595 56 L 675 56"
            stroke={hasLag ? "var(--color-accent)" : "var(--color-ok)"}
            strokeWidth="1.5"
            strokeDasharray="6 14"
            animate={{ strokeDashoffset: [0, -40] }}
            transition={{ repeat: Infinity, duration: hasLag ? 2.6 : 1.5, ease: "linear" }}
          />
          <motion.path
            d="M 515 100 L 565 100 L 595 144 L 675 144"
            stroke="var(--color-cool)"
            strokeWidth="1.5"
            strokeDasharray="6 14"
            animate={{ strokeDashoffset: [0, -40] }}
            transition={{ repeat: Infinity, duration: 2.0, ease: "linear" }}
          />

          {/* Crisp square pulse markers along bus */}
          <rect width="5" height="5" x="-2.5" y="-2.5" fill="var(--color-cool)">
            <animateMotion dur="2.4s" repeatCount="indefinite">
              <mpath href="#bus-in-top" />
            </animateMotion>
          </rect>
          <rect
            width="5"
            height="5"
            x="-2.5"
            y="-2.5"
            fill={hasLag ? "var(--color-accent)" : "var(--color-ok)"}
          >
            <animateMotion dur="2.1s" repeatCount="indefinite" begin="0.5s">
              <mpath href="#bus-out-top" />
            </animateMotion>
          </rect>

          {/* Left: Topics */}
          <g onClick={() => onSelectNode?.("topics")} className="cursor-pointer">
            <rect
              x="16"
              y="28"
              width="169"
              height="56"
              rx="6"
              fill="var(--color-paper-3)"
              stroke="var(--color-rule-2)"
            />
            <text x="30" y="50" fill="var(--color-muted)" fontSize="11" fontWeight="500">
              Topics
            </text>
            <text
              x="30"
              y="71"
              fill="var(--color-cool)"
              fontSize="14"
              fontFamily="var(--font-measured)"
            >
              {topics.length} active
            </text>
          </g>

          {/* Left: Partitions */}
          <g onClick={() => onSelectNode?.("topics")} className="cursor-pointer">
            <rect
              x="16"
              y="116"
              width="169"
              height="56"
              rx="6"
              fill="var(--color-paper-3)"
              stroke="var(--color-rule-2)"
            />
            <text x="30" y="138" fill="var(--color-muted)" fontSize="11" fontWeight="500">
              Partitions
            </text>
            <text
              x="30"
              y="159"
              fill="var(--color-cool)"
              fontSize="14"
              fontFamily="var(--font-measured)"
            >
              {overview?.partitionCount ?? 0} total
            </text>
          </g>

          {/* Center: Cluster Hub */}
          <g>
            <rect
              x="345"
              y="62"
              width="170"
              height="76"
              rx="8"
              fill="var(--color-paper-3)"
              stroke={connected ? "var(--color-cool)" : "var(--color-accent)"}
              strokeWidth="1.5"
            />
            <text x="361" y="85" fill="var(--color-muted)" fontSize="11" fontWeight="500">
              Cluster hub
            </text>
            <text x="361" y="106" fill="var(--color-ink)" fontSize="14" fontWeight="500">
              {overview?.clusterName || "local-kraft"}
            </text>
            <text
              x="361"
              y="125"
              fill="var(--color-cool)"
              fontSize="12"
              fontFamily="var(--font-measured)"
            >
              {brokerCount} broker{brokerCount === 1 ? "" : "s"}
            </text>
          </g>

          {/* Right: Consumer Groups */}
          <g onClick={() => onSelectNode?.("consumers")} className="cursor-pointer">
            <rect
              x="675"
              y="28"
              width="169"
              height="56"
              rx="6"
              fill="var(--color-paper-3)"
              stroke={hasLag ? "var(--color-accent)" : "var(--color-rule-2)"}
            />
            <text x="689" y="50" fill="var(--color-muted)" fontSize="11" fontWeight="500">
              Consumer groups
            </text>
            <text
              x="689"
              y="71"
              fill={hasLag ? "var(--color-accent)" : "var(--color-ok)"}
              fontSize="14"
              fontFamily="var(--font-measured)"
            >
              {groups.length} groups / {overview?.totalConsumerLag ?? 0} lag
            </text>
          </g>

          {/* Right: MCP & AI */}
          <g onClick={() => onSelectNode?.("ai")} className="cursor-pointer">
            <rect
              x="675"
              y="116"
              width="169"
              height="56"
              rx="6"
              fill="var(--color-paper-3)"
              stroke="var(--color-rule-2)"
            />
            <text x="689" y="138" fill="var(--color-muted)" fontSize="11" fontWeight="500">
              MCP &amp; AI copilot
            </text>
            <text
              x="689"
              y="159"
              fill="var(--color-cool)"
              fontSize="14"
              fontFamily="var(--font-measured)"
            >
              PII guard active
            </text>
          </g>
        </svg>
      </div>
    </section>
  );
}
