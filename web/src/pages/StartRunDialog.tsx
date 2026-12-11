import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useEffect, useId, useRef, useState, type FormEvent, type KeyboardEvent } from "react";
import { useNavigate } from "react-router";
import { api, type Workflow } from "../api/client";
import { ErrorState } from "../components/ui";

const MAX_INPUT_BYTES = 256 * 1024; // StartRunRequest.input limit

/** parseInput checks the run input the user typed: a JSON object within the API's size limit. */
export function parseInput(text: string): { value: Record<string, unknown> } | { error: string } {
  if (new TextEncoder().encode(text).length > MAX_INPUT_BYTES)
    return { error: "Input is larger than 256 KiB." };
  let v: unknown;
  try {
    v = JSON.parse(text.trim() === "" ? "{}" : text);
  } catch (err) {
    return { error: `Input is not valid JSON: ${err instanceof Error ? err.message : String(err)}` };
  }
  if (typeof v !== "object" || v === null || Array.isArray(v))
    return { error: "Input must be a JSON object." };
  return { value: v as Record<string, unknown> };
}

/**
 * StartRunDialog starts a run of a definition. Its idempotency key is made once per opening, so a
 * double submit or a retry after a lost response returns the same run instead of a second one.
 */
export function StartRunDialog({ workflow, onClose }: { workflow: Workflow; onClose: () => void }) {
  const [text, setText] = useState("{}");
  const [idemKey] = useState(() => crypto.randomUUID());
  const [inputError, setInputError] = useState<string | null>(null);
  const navigate = useNavigate();
  const qc = useQueryClient();
  const titleId = useId();
  const inputId = useId();
  const errorId = useId();
  const area = useRef<HTMLTextAreaElement>(null);

  useEffect(() => {
    const opener = document.activeElement as HTMLElement | null;
    area.current?.focus();
    return () => opener?.focus?.();
  }, []);

  const start = useMutation({
    mutationFn: (input: Record<string, unknown>) => api.startRun(workflow.id, input, idemKey),
    onSuccess: (run) => {
      void qc.invalidateQueries({ queryKey: ["runs"] });
      navigate(`/runs/${encodeURIComponent(run.id)}`);
    },
  });

  function submit(e: FormEvent) {
    e.preventDefault();
    const parsed = parseInput(text);
    if ("error" in parsed) {
      setInputError(parsed.error);
      return;
    }
    setInputError(null);
    start.mutate(parsed.value);
  }

  function onKeyDown(e: KeyboardEvent) {
    if (e.key === "Escape" && !start.isPending) onClose();
  }

  return (
    <div className="backdrop">
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby={titleId}
        className="dialog card"
        onKeyDown={onKeyDown}
      >
        <form onSubmit={submit}>
          <h2 id={titleId}>
            Start a run of {workflow.name} v{workflow.version}
          </h2>
          <label htmlFor={inputId}>Run input (JSON object)</label>
          <textarea
            id={inputId}
            ref={area}
            rows={10}
            spellCheck={false}
            value={text}
            onChange={(e) => setText(e.target.value)}
            aria-invalid={inputError ? true : undefined}
            aria-describedby={inputError ? errorId : undefined}
          />
          {inputError && (
            <p id={errorId} role="alert" className="form-error">
              {inputError}
            </p>
          )}
          <p className="hint">
            Idempotency key <code>{idemKey}</code>: submitting again returns the same run.
          </p>
          {start.isError && <ErrorState error={start.error} />}
          <div className="actions">
            <button type="button" className="secondary" onClick={onClose} disabled={start.isPending}>
              Cancel
            </button>
            <button type="submit" disabled={start.isPending}>
              {start.isPending ? "Starting…" : "Start run"}
            </button>
          </div>
        </form>
      </div>
    </div>
  );
}
