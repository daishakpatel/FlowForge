import { toYAML } from "./yaml";

describe("toYAML", () => {
  it("renders a definition as block YAML with every string quoted", () => {
    const def = {
      name: "demo",
      version: 2,
      on_failure: "fail",
      tasks: [
        { id: "a", depends_on: [], retry: { max_attempts: 3 } },
        { id: "b", depends_on: ["a"], config: { url: "http://x/y: z", flag: true, none: null } },
      ],
    };
    expect(toYAML(def)).toBe(
      [
        'name: "demo"',
        "version: 2",
        'on_failure: "fail"',
        "tasks:",
        '  - id: "a"',
        "    depends_on: []",
        "    retry:",
        "      max_attempts: 3",
        '  - id: "b"',
        "    depends_on:",
        '      - "a"',
        "    config:",
        '      url: "http://x/y: z"',
        "      flag: true",
        "      none: null",
        "",
      ].join("\n"),
    );
  });

  it("quotes keys that are not plain, and renders nested lists and empty maps", () => {
    expect(toYAML({ "a key": [[1, 2]], e: {} })).toBe('"a key":\n  - - 1\n    - 2\ne: {}\n');
  });
});
