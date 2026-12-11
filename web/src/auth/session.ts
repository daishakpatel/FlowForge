import { create } from "zustand";
import type { Me, Role } from "../api/client";

/**
 * Where the API key lives (docs/architecture/web-ui.md, "Auth storage"): in memory and in
 * sessionStorage, so it survives a reload of this tab but not closing it, and is never shared with
 * other tabs or written to localStorage. Any script on the page could read it either way; the
 * dashboard renders API and model text as plain text and loads no third-party scripts.
 */
export const STORAGE_KEY = "flowforge.apiKey";

interface Session {
  token: string | null;
  me: Me | null;
  login: (token: string, me: Me) => void;
  setMe: (me: Me) => void;
  logout: () => void;
}

export const useSession = create<Session>((set) => ({
  token: globalThis.sessionStorage?.getItem(STORAGE_KEY) ?? null,
  me: null,
  login: (token, me) => {
    sessionStorage.setItem(STORAGE_KEY, token);
    set({ token, me });
  },
  setMe: (me) => set({ me }),
  logout: () => {
    sessionStorage.removeItem(STORAGE_KEY);
    set({ token: null, me: null });
  },
}));

/** canOperate: the role may start and control runs. The API still checks every call. */
export function canOperate(role: Role | undefined): boolean {
  return role === "operator" || role === "admin";
}

/** sessionApi wires the API client to the session (main.tsx): its key, and logout on a 401. */
export const sessionApi = {
  token: () => useSession.getState().token,
  onUnauthorized: () => useSession.getState().logout(),
};
