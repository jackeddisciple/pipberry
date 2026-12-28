const color = (scope: string[], foreground: string, fontStyle?: string) => ({ scope, settings: { foreground, ...(fontStyle && { fontStyle }) } });

/** Code in white and grey, with a quiet green for what is quoted. Pink stays out of it. */
export const theme = {
  name: "pipberry",
  type: "dark" as const,
  colors: { "editor.background": "#0a0a0b", "editor.foreground": "#e8e8ed", "editor.selectionBackground": "#ffffff2e" },
  settings: [
    { settings: { foreground: "#e8e8ed", background: "#0a0a0b" } },
    color(["comment", "punctuation.definition.comment"], "#8e8e93"),
    color(["keyword", "storage", "keyword.operator.expression", "entity.name.tag"], "#a1a1a8"),
    color(["string", "punctuation.definition.string", "string.quoted"], "#8fd9bb"),
    color(["constant", "constant.numeric", "constant.language", "constant.other.option", "variable.parameter", "string.unquoted.argument"], "#c7c7cc"),
    color(["entity.name.function", "support.function", "meta.function-call", "entity.name.command", "support.type.property-name"], "#ffffff"),
    color(["entity.name.type", "support.type", "support.class", "entity.name.package"], "#d1d1d6"),
    color(["keyword.operator", "punctuation", "meta.brace"], "#98989d"),
    color(["markup.deleted"], "#e5806b"),
    color(["markup.inserted"], "#8fd9bb"),
  ],
};
