import { create } from "zustand";

interface Toast {
  id: number;
  message: string;
  tone: "ok" | "bad";
}

export const useToasts = create<{ items: Toast[] }>(() => ({ items: [] }));
let next = 1;

const dismiss = (id: number) => useToasts.setState((s) => ({ items: s.items.filter((t) => t.id !== id) }));

/** toast shows an action's result for 6 s (07.02: result toasts); a message already shown is not repeated. */
export function toast(message: string, tone: Toast["tone"] = "ok"): void {
  if (useToasts.getState().items.some((t) => t.message === message)) return;
  const id = next++;
  useToasts.setState((s) => ({ items: [...s.items, { id, message, tone }] }));
  setTimeout(() => dismiss(id), 6000);
}

/** Toasts is the live region the toasts appear in; Layout renders it once. */
export function Toasts() {
  const items = useToasts((s) => s.items);
  return (
    <div className="toasts" role="status" aria-live="polite">
      {items.map((t) => (
        <div key={t.id} className={`toast toast-${t.tone}`}>
          <span>{t.message}</span>
          <button type="button" className="link" aria-label="Dismiss" onClick={() => dismiss(t.id)}>
            ×
          </button>
        </div>
      ))}
    </div>
  );
}
