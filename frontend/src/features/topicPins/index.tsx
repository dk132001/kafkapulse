/// <reference types="vite/client" />
import { useState } from "react";
import { Pin } from "lucide-react";
import type { ClusterProfile, Principal } from "../../types";

export const pinsEnabled = import.meta.env.VITE_TOPIC_PINS === "true";

export function useTopicPins(clusters: ClusterProfile[], principal: Principal | null) {
  const scope = pinsEnabled ? JSON.stringify([
    clusters.find(c => c.active)?.id, principal?.sub, principal?.username, principal?.effectiveRole,
  ]) : "";
  const [state, setState] = useState(() => ({ scope, names: new Set<string>() }));
  const clear = () => setState({ scope, names: new Set<string>() });
  // Reset during render so a different session never paints the old shortcuts.
  if (state.scope !== scope) clear();

  function toggle(name: string) {
    setState(previous => {
      const names = new Set(previous.names);
      if (names.has(name)) names.delete(name);
      else names.add(name);
      return { scope, names };
    });
  }
  return { names: state.names, toggle, clear };
}

export function TopicPin({ name, pins }: {
  name: string;
  pins: ReturnType<typeof useTopicPins>;
}) {
  return (
    <button
      type="button"
      aria-label={`Pin ${name}`}
      aria-pressed={pins.names.has(name)}
      title={pins.names.has(name) ? "Unpin topic" : "Pin for this session"}
      onClick={() => pins.toggle(name)}
      className="grid w-10 shrink-0 place-items-center text-[var(--color-muted)] hover:text-[var(--color-ink)] aria-pressed:text-[var(--color-accent)] focus-visible:outline-offset-[-3px]"
    >
      <Pin aria-hidden="true" size={15} fill={pins.names.has(name) ? "currentColor" : "none"} />
    </button>
  );
}
