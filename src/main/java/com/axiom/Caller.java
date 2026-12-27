package com.axiom;

import java.util.Set;

/**
 * Who is making a tool call. An Eve (빌레) key reaches only assistant tools and its own vault space;
 * every other caller reaches everything except vaults.
 */
record Caller(String scope, String space) {
    static final String FULL_SCOPE = "full";
    static final String EVE_SCOPE = "eve";
    static final Caller FULL = new Caller(FULL_SCOPE, "");
    /** The space is fixed rather than tied to one key, so a replacement key still finds the backups. */
    static final Caller EVE = new Caller(EVE_SCOPE, "eve");

    private static final Set<String> VAULT_TOOLS = Set.of("vault_put", "vault_list", "vault_get", "vault_delete");
    private static final Set<String> TASK_TOOLS = Set.of("get_task_status", "get_task_result", "acknowledge_task", "cancel_task");

    /** Keys issued before scopes existed have none and stay full. Anything unrecognized gets no access. */
    static Caller fromRecord(String scope, String space) {
        if (scope == null || scope.equals(FULL_SCOPE)) return FULL;
        if (scope.equals(EVE_SCOPE) && EVE.space().equals(space)) return EVE;
        return null;
    }

    boolean isEve() { return EVE_SCOPE.equals(scope); }

    /** @param batchTool the tool submit_batch would run; ignored for other tools */
    void requireAllowed(String tool, String batchTool) {
        boolean allowed = isEve()
            ? VAULT_TOOLS.contains(tool) || EveAssist.TOOLS.contains(tool) || TASK_TOOLS.contains(tool)
                || (tool.equals("submit_batch") && EveAssist.TOOLS.contains(batchTool))
            : !VAULT_TOOLS.contains(tool);
        if (!allowed) {
            throw new IllegalArgumentException(isEve()
                ? "빌레 전용 키로는 쓸 수 없는 도구입니다: " + tool
                : "보관함은 빌레 전용 키로만 쓸 수 있습니다.");
        }
    }

    static boolean isVaultTool(String tool) { return VAULT_TOOLS.contains(tool); }
}
