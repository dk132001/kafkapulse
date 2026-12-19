import { motion } from "motion/react";

export function BackpressureGauge({
  score,
  status,
  lagDelta,
}: {
  score: number;
  status: "nominal" | "elevated" | "critical";
  lagDelta: number;
}) {
  const clamped = Math.max(0, Math.min(100, score));
  const radius = 46;
  const circumference = Math.PI * radius; // semicircle
  const dashOffset = circumference * (1 - clamped / 100);

  const color =
    status === "critical"
      ? "var(--color-bad)"
      : status === "elevated"
      ? "var(--color-accent)"
      : "var(--color-ok)";

  const softBg =
    status === "critical"
      ? "var(--color-bad-soft)"
      : status === "elevated"
      ? "var(--color-accent-soft)"
      : "var(--color-ok-soft)";

  return (
    <div className="flex flex-col items-center justify-between gap-2">
      <svg viewBox="0 0 120 72" className="w-full max-w-[190px] overflow-visible">
        <path
          d="M 14 62 A 46 46 0 0 1 106 62"
          fill="none"
          stroke="var(--color-rule)"
          strokeWidth="9"
          strokeLinecap="round"
        />
        <motion.path
          d="M 14 62 A 46 46 0 0 1 106 62"
          fill="none"
          stroke={color}
          strokeWidth="9"
          strokeLinecap="round"
          strokeDasharray={circumference}
          initial={{ strokeDashoffset: circumference }}
          animate={{ strokeDashoffset: dashOffset }}
          transition={{ duration: 0.45, ease: "easeOut" }}
        />
        <text
          x="60"
          y="54"
          textAnchor="middle"
          className="font-measured"
          style={{ fill: "var(--color-ink)", fontSize: "24px", fontWeight: 500 }}
        >
          {clamped}
        </text>
        <text
          x="60"
          y="68"
          textAnchor="middle"
          style={{ fill: "var(--color-muted)", fontSize: "9px", letterSpacing: "0.08em" }}
        >
          PRESSURE INDEX
        </text>
      </svg>

      <div className="flex items-center gap-2 text-[12px]">
        <span
          className="rounded-[var(--radius-chip)] px-2 py-0.5 font-medium uppercase"
          style={{ backgroundColor: softBg, color }}
        >
          {status}
        </span>
        <span className="font-measured text-[var(--color-muted)]">
          {lagDelta > 0 ? `+${lagDelta}` : lagDelta}/s lag
        </span>
      </div>
    </div>
  );
}

export function SparklineChart({
  values,
  color = "var(--color-cool)",
  height = 84,
  unit = "",
  label,
}: {
  values: number[];
  color?: string;
  height?: number;
  unit?: string;
  label?: string;
}) {
  const width = 320;
  const pad = 6;
  const safe = values.length > 0 ? values : [0, 0];
  const min = Math.min(...safe);
  const max = Math.max(...safe);
  const span = max - min || 1;

  const pts = safe.map((v, i) => {
    const x =
      safe.length === 1
        ? width / 2
        : pad + (i / (safe.length - 1)) * (width - pad * 2);
    const y = height - pad - ((v - min) / span) * (height - pad * 2);
    return `${x.toFixed(1)},${y.toFixed(1)}`;
  });

  const linePath = `M ${pts.join(" L ")}`;
  const areaPath = `${linePath} L ${(width - pad).toFixed(1)},${(height - pad).toFixed(1)} L ${pad},${(height - pad).toFixed(1)} Z`;
  const latest = safe[safe.length - 1] ?? 0;

  return (
    <div className="space-y-1.5">
      {label && (
        <div className="flex items-baseline justify-between text-[12px]">
          <span className="text-[var(--color-muted)]">{label}</span>
          <span className="font-measured" style={{ color }}>
            {Number.isInteger(latest) ? latest : latest.toFixed(2)}
            {unit}
          </span>
        </div>
      )}
      <svg
        viewBox={`0 0 ${width} ${height}`}
        className="w-full overflow-visible"
        preserveAspectRatio="none"
        style={{ height }}
      >
        <path d={areaPath} fill={color} fillOpacity="0.12" />
        <path
          d={linePath}
          fill="none"
          stroke={color}
          strokeWidth="2"
          strokeLinejoin="round"
          strokeLinecap="round"
        />
      </svg>
      <div className="flex justify-between font-measured text-[10px] text-[var(--color-muted)]">
        <span>min {Number.isInteger(min) ? min : min.toFixed(1)}{unit}</span>
        <span>max {Number.isInteger(max) ? max : max.toFixed(1)}{unit}</span>
      </div>
    </div>
  );
}
