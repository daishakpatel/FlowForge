import { useMutation, useQueryClient } from "@tanstack/react-query";
import { useState } from "react";
import { api, type Run, type RunStatus } from "../../api/client";
import { canOperate, useSession } from "../../auth/session";
import { ConfirmDialog } from "../../components/ConfirmDialog";
import { toast } from "../../components/Toasts";

type Kind = "cancel" | "pause" | "resume" | "retry";

interface Action {
  label: string;
  body: string;
  done: string;
  reason?: boolean;
  allowed: (r: Run) => boolean;
  call: (r: Run, reason: string, key: string) => Promise<unknown>;
}

const live = (r: Run, ...s: RunStatus[]) => s.includes(r.status) && !r.cancel_requested;

/** ACTIONS are the run actions, offered only in the states the API accepts them in (00E §5). */
export const ACTIONS: Record<Kind, Action> = {
  pause: {
    label: "Pause",
    body: "No more of this run's tasks start; running attempts finish. The workflow deadline keeps running.",
    done: "Run paused.",
    allowed: (r) => live(r, "RUNNING"),
    call: (r, _, key) => api.pauseRun(r.id, key),
  },
  resume: {
    label: "Resume",
    body: "The scheduler picks the run up again at once.",
    done: "Run resumed.",
    allowed: (r) => live(r, "PAUSED"),
    call: (r, _, key) => api.resumeRun(r.id, key),
  },
  retry: {
    label: "Retry failed tasks",
    body: "Every FAILED and TIMED_OUT task, and each descendant that did not succeed, runs again as a new instance; the old ones stay as history.",
    done: "Failed tasks are running again.",
    reason: true,
    allowed: (r) => live(r, "FAILED", "NEEDS_ATTENTION"),
    call: (r, reason, key) => api.retryRun(r.id, reason, key),
  },
  cancel: {
    label: "Cancel run",
    body: "Tasks that have not started are cancelled at once; running attempts stop at their next heartbeat, or after the grace period.",
    done: "Cancel requested.",
    allowed: (r) => live(r, "CREATED", "RUNNING", "PAUSED", "NEEDS_ATTENTION"),
    call: (r, _, key) => api.cancelRun(r.id, key),
  },
};

/** RunActions offers an operator the actions the run's state allows, each confirmed first. */
export function RunActions({ run }: { run: Run }) {
  const role = useSession((s) => s.me?.role);
  const [open, setOpen] = useState<Kind>();
  if (!canOperate(role)) return null;
  const kinds = (Object.keys(ACTIONS) as Kind[]).filter((k) => ACTIONS[k].allowed(run));
  if (kinds.length === 0) return null;
  return (
    <div className="actions run-actions">
      {kinds.map((k) => (
        <button
          key={k}
          type="button"
          className={k === "cancel" ? "danger" : "secondary"}
          onClick={() => setOpen(k)}
        >
          {ACTIONS[k].label}
        </button>
      ))}
      {open && <ActionDialog run={run} kind={open} onClose={() => setOpen(undefined)} />}
    </div>
  );
}

function ActionDialog({ run, kind, onClose }: { run: Run; kind: Kind; onClose: () => void }) {
  const a = ACTIONS[kind];
  const [key] = useState(() => crypto.randomUUID()); // one per confirmation, kept across a retry
  const qc = useQueryClient();
  const m = useMutation({
    mutationFn: (reason: string) => a.call(run, reason, key),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ["run", run.id] });
      void qc.invalidateQueries({ queryKey: ["runs"] });
      toast(a.done);
      onClose();
    },
  });
  return (
    <ConfirmDialog
      title={`${a.label}?`}
      confirmLabel={a.label}
      reason={a.reason}
      pending={m.isPending}
      error={m.error}
      onConfirm={(reason) => m.mutate(reason)}
      onClose={onClose}
    >
      <p>{a.body}</p>
    </ConfirmDialog>
  );
}

/** RerunTask reruns one failed task of a FAILED or NEEDS_ATTENTION run (operator). */
export function RerunTask({ run, taskKey }: { run: Run; taskKey: string }) {
  const role = useSession((s) => s.me?.role);
  const [open, setOpen] = useState(false);
  const [key, setKey] = useState("");
  const qc = useQueryClient();
  const m = useMutation({
    mutationFn: (reason: string) => api.rerunTasks(run.id, [taskKey], reason, key),
    onSuccess: () => {
      void qc.invalidateQueries({ queryKey: ["run", run.id] });
      void qc.invalidateQueries({ queryKey: ["runs"] });
      toast(`Task ${taskKey} is running again.`);
      setOpen(false);
    },
  });
  if (!canOperate(role) || !live(run, "FAILED", "NEEDS_ATTENTION")) return null;
  return (
    <>
      <button
        type="button"
        className="secondary"
        onClick={() => {
          setKey(crypto.randomUUID());
          m.reset();
          setOpen(true);
        }}
      >
        Rerun this task
      </button>
      {open && (
        <ConfirmDialog
          title={`Rerun ${taskKey}?`}
          confirmLabel="Rerun"
          reason
          pending={m.isPending}
          error={m.error}
          onConfirm={(reason) => m.mutate(reason)}
          onClose={() => setOpen(false)}
        >
          <p>
            The task, and each descendant that did not succeed, runs again as a new instance; the old one
            stays as history.
          </p>
        </ConfirmDialog>
      )}
    </>
  );
}
