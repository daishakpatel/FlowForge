import { useSession } from "../auth/session";
import { Empty } from "../components/ui";

/** Placeholder is a nav section whose screens arrive in a later task. */
export function Placeholder({ title, task }: { title: string; task: string }) {
  return (
    <section>
      <h1>{title}</h1>
      <Empty title={`This view arrives with task ${task}.`} />
    </section>
  );
}

/** SettingsPage shows which key this tab uses; the key itself is never shown. */
export function SettingsPage() {
  const { me, logout } = useSession();
  return (
    <section>
      <h1>Settings</h1>
      <dl className="facts">
        <dt>Key name</dt>
        <dd>{me?.name}</dd>
        <dt>Key ID</dt>
        <dd>
          <code>{me?.key_id}</code>
        </dd>
        <dt>Role</dt>
        <dd>{me?.role}</dd>
      </dl>
      <p className="hint">
        The key is kept in this tab&apos;s session storage only. Closing the tab or signing out forgets it.
      </p>
      <button type="button" onClick={logout}>
        Sign out
      </button>
    </section>
  );
}
