import { useEffect } from "react";
import { animate, motion, useMotionValue, useTransform } from "motion/react";
import type { PartitionDetail } from "../types";

export function AnimatedNumber({ value }: { value: number }) {
  const mv = useMotionValue(0);
  const rounded = useTransform(mv, (latest) =>
    Math.round(latest).toLocaleString()
  );

  useEffect(() => {
    const controls = animate(mv, value, {
      duration: 0.45,
      ease: [0.16, 1, 0.3, 1],
    });
    return () => controls.stop();
  }, [value, mv]);

  return <motion.span className="font-measured">{rounded}</motion.span>;
}

export function PartitionMatrix({
  partitions,
}: {
  partitions: PartitionDetail[];
}) {
  if (!partitions.length) return null;

  return (
    <div className="flex flex-wrap items-center gap-2 border-b border-[var(--color-rule)] bg-[var(--color-paper-3)] px-4 py-2.5">
      <span className="text-[12px] font-medium text-[var(--color-muted)]">
        Partition offsets
      </span>
      {partitions.map((p) => {
        const healthy = p.isr.length >= p.replicas.length;
        const depth = Math.max(0, p.highOffset - p.lowOffset);
        return (
          <span
            key={p.partition}
            title={`Partition ${p.partition}, Leader ${p.leader}, Offsets ${p.lowOffset} to ${p.highOffset}`}
            className="font-measured inline-flex items-center gap-1.5 rounded-[var(--radius-chip)] border px-2 py-0.5 text-[12px]"
            style={{
              borderColor: healthy ? "var(--color-rule-2)" : "var(--color-accent)",
              backgroundColor: healthy ? "var(--color-paper-2)" : "var(--color-accent-soft)",
              color: healthy ? "var(--color-cool)" : "var(--color-accent)",
            }}
          >
            <span>P{p.partition}</span>
            <span className="text-[var(--color-muted)]">{depth}</span>
          </span>
        );
      })}
    </div>
  );
}
