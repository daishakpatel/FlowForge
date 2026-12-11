import { useEffect, useId, useRef, useState, type FormEvent, type ReactNode } from "react";
import { ErrorState } from "./ui";

/**
 * ConfirmDialog asks before an action that changes a run. With reason, it asks for one (required,
 * at most 1000 characters, as RerunRequest.reason). Focus moves in on open and back on close;
 * Escape cancels unless the action is under way. With confirmText, the action stays disabled until
 * that text is typed (07.03: a high-risk approval).
 */
export function ConfirmDialog({
  title,
  children,
  confirmLabel,
  reason = false,
  confirmText,
  pending,
  error,
  onConfirm,
  onClose,
}: {
  title: string;
  children: ReactNode;
  confirmLabel: string;
  reason?: boolean;
  confirmText?: string;
  pending: boolean;
  error: unknown;
  onConfirm: (reason: string) => void;
  onClose: () => void;
}) {
  const [text, setText] = useState("");
  const [typed, setTyped] = useState("");
  const titleId = useId();
  const reasonId = useId();
  const typedId = useId();
  const reasonBox = useRef<HTMLInputElement>(null);
  const typedBox = useRef<HTMLInputElement>(null);
  const cancel = useRef<HTMLButtonElement>(null);
  useEffect(() => {
    const opener = document.activeElement as HTMLElement | null;
    (reasonBox.current ?? typedBox.current ?? cancel.current)?.focus();
    return () => opener?.focus?.();
  }, []);

  function submit(e: FormEvent) {
    e.preventDefault();
    onConfirm(text.trim());
  }

  return (
    <div className="backdrop">
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className="dialog card"
        onKeyDown={(e) => {
          if (e.key === "Escape" && !pending) onClose();
        }}
      >
        <form onSubmit={submit}>
          <h2 id={titleId}>{title}</h2>
          {children}
          {reason && (
            <>
              <label htmlFor={reasonId}>Reason</label>
              <input
                id={reasonId}
                ref={reasonBox}
                required
                maxLength={1000}
                value={text}
                onChange={(e) => setText(e.target.value)}
              />
            </>
          )}
          {confirmText !== undefined && (
            <>
              <label htmlFor={typedId}>
                Type <code>{confirmText}</code> to confirm
              </label>
              <input
                id={typedId}
                ref={typedBox}
                autoComplete="off"
                value={typed}
                onChange={(e) => setTyped(e.target.value)}
              />
            </>
          )}
          {error != null && <ErrorState error={error} />}
          <div className="actions">
            <button type="button" className="secondary" onClick={onClose} disabled={pending} ref={cancel}>
              Cancel
            </button>
            <button
              type="submit"
              disabled={
                pending ||
                (reason && text.trim() === "") ||
                (confirmText !== undefined && typed !== confirmText)
              }
            >
              {pending ? "Working…" : confirmLabel}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
