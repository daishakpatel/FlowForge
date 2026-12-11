import { useState } from "react";
import { Link, useNavigate } from "react-router";
import { api } from "../../api/client";
import { parseRef, resolveLink, staticLink } from "../../lib/report";
import { toast } from "../Toasts";

/**
 * EvidenceChip shows one evidence ref and opens the dashboard view it names: a run, worker,
 * definition or market-data view directly, a task, attempt or log range after looking up its run.
 * A knowledge-base chunk, a db snapshot and an unknown ref have no view; an unknown ref and one
 * the report's evidence lacks (supported false) carry a warning. The ref is model output: it is
 * shown as text and only ever becomes a link the dashboard built.
 */
export function EvidenceChip({ refId, supported = true }: { refId: string; supported?: boolean }) {
  const navigate = useNavigate();
  const [busy, setBusy] = useState(false);
  const ref = parseRef(refId);
  const label = <code>{refId}</code>;
  const link = staticLink(ref);

  let chip;
  if (link) {
    chip = (
      <Link className="chip" to={link}>
        {label}
      </Link>
    );
  } else if (ref.kind === "task" || ref.kind === "attempt" || ref.kind === "log") {
    const open = async () => {
      setBusy(true);
      try {
        const to = await resolveLink(ref, api);
        if (to) void navigate(to);
      } catch {
        toast(`Could not open ${refId}: it was not found.`, "bad");
      } finally {
        setBusy(false);
      }
    };
    chip = (
      <button type="button" className="chip" onClick={() => void open()} disabled={busy}>
        {label}
      </button>
    );
  } else {
    chip = (
      <span className="chip">
        {label} {ref.kind === "kb" && <span className="muted">knowledge base</span>}
      </span>
    );
  }
  return (
    <span className="evidence">
      {chip}
      {ref.kind === "unknown" && <span className="badge badge-warn">unsupported reference</span>}
      {!supported && <span className="badge badge-warn">not in the report's evidence</span>}
    </span>
  );
}
