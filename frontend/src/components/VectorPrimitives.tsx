import type { MouseEvent, ReactNode } from "react";
import { motion } from "motion/react";

export function SpotlightBentoTile({
  children,
  className = "bento-tile",
}: {
  children: ReactNode;
  className?: string;
}) {
  const onMouseMove = (e: MouseEvent<HTMLDivElement>) => {
    const rect = e.currentTarget.getBoundingClientRect();
    e.currentTarget.style.setProperty("--mx", `${e.clientX - rect.left}px`);
    e.currentTarget.style.setProperty("--my", `${e.clientY - rect.top}px`);
  };

  return (
    <div onMouseMove={onMouseMove} className={`spotlight-tile ${className}`}>
      {children}
    </div>
  );
}

export function LiquidToggle({
  checked,
  onChange,
  disabled,
  label,
}: {
  checked: boolean;
  onChange: (next: boolean) => void;
  disabled?: boolean;
  label?: string;
}) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      aria-label={label || "Toggle"}
      disabled={disabled}
      onClick={() => onChange(!checked)}
      className="relative inline-flex h-5 w-9 shrink-0 items-center rounded-full border transition-colors disabled:opacity-40"
      style={{
        backgroundColor: checked ? "var(--color-accent)" : "var(--color-paper-3)",
        borderColor: checked ? "var(--color-accent)" : "var(--color-rule-2)",
      }}
    >
      <motion.span
        layout
        transition={{ type: "spring", stiffness: 520, damping: 32 }}
        className="h-3.5 w-3.5 rounded-full shadow-sm"
        style={{
          backgroundColor: checked ? "var(--color-accent-ink)" : "var(--color-muted)",
          marginLeft: checked ? "18px" : "2px",
        }}
      />
    </button>
  );
}

export function SegmentedControl<T extends string>({
  options,
  value,
  onChange,
  layoutGroup,
}: {
  options: { id: T; label: string }[];
  value: T;
  onChange: (next: T) => void;
  layoutGroup: string;
}) {
  return (
    <div className="relative inline-flex items-center rounded-[var(--radius-control)] border border-[var(--color-rule-2)] bg-[var(--color-paper-3)] p-0.5 text-[12px]">
      {options.map((opt) => {
        const active = opt.id === value;
        return (
          <button
            key={opt.id}
            type="button"
            onClick={() => onChange(opt.id)}
            className="relative z-10 px-2.5 py-1 font-medium uppercase transition-colors"
            style={{ color: active ? "var(--color-cool)" : "var(--color-muted)" }}
          >
            {active && (
              <motion.span
                layoutId={layoutGroup}
                transition={{ type: "spring", stiffness: 460, damping: 34 }}
                className="absolute inset-0 -z-10 rounded-[4px] border border-[var(--color-rule)] bg-[var(--color-paper-2)]"
              />
            )}
            {opt.label}
          </button>
        );
      })}
    </div>
  );
}

export function LivePulseBadge({
  connected,
  label,
}: {
  connected: boolean;
  label: string;
}) {
  const color = connected ? "var(--color-ok)" : "var(--color-bad)";
  return (
    <span
      className="inline-flex items-center gap-1.5 rounded-full border px-2.5 py-1 text-[11px] font-medium"
      style={{
        borderColor: connected ? "oklch(38% 0.08 150 / 0.6)" : "oklch(40% 0.09 25 / 0.6)",
        backgroundColor: connected ? "var(--color-ok-soft)" : "var(--color-bad-soft)",
        color,
      }}
    >
      <span className="relative flex h-2 w-2">
        {connected && (
          <span
            className="absolute inline-flex h-full w-full animate-ping rounded-full opacity-70"
            style={{ backgroundColor: color }}
          />
        )}
        <span
          className="relative inline-flex h-2 w-2 rounded-full"
          style={{ backgroundColor: color }}
        />
      </span>
      <span className="font-measured">{label}</span>
    </span>
  );
}
