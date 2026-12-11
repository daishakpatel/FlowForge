import { toast, useToasts } from "./Toasts";

describe("toast", () => {
  beforeEach(() => useToasts.setState({ items: [] }));

  it("shows a message once while it is still on screen", () => {
    // One AI report with five proposals sends five approval.requested events.
    for (let i = 0; i < 5; i++) toast("The AI proposed an action that needs approval.");
    toast("Run cancelled.");
    expect(useToasts.getState().items.map((t) => t.message)).toEqual([
      "The AI proposed an action that needs approval.",
      "Run cancelled.",
    ]);
  });
});
