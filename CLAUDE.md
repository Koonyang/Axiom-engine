# Axiom Engine development rules

- Preserve the modular architecture.
- Never enable arbitrary host-side code execution.
- Never write application logs to stdout; stdout is reserved for MCP JSON-RPC.
- Validate all tool inputs and confine file access to data/input and data/output.
- Add unit tests for each new tool.
- Keep tool schemas accurate and descriptions concise.
- Do not claim Docker isolation is implemented until tested end-to-end.
- Prefer bounded-memory processing for large files.
- Before changing dependencies, explain the reason and compatibility.
