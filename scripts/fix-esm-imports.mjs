// TypeScript preserves import specifiers when it emits ESM. The source tree uses
// extensionless relative imports and a build-only proto alias, neither of which
// Node resolves from an installed package. Rewrite only parsed module specifiers
// in emitted JS and declarations; leave source and generated code untouched.
import { existsSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { dirname, join, relative, resolve, sep } from "node:path";
import ts from "typescript";

const dist = resolve("dist");

function filesUnder(dir) {
  return readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    return entry.isDirectory() ? filesUnder(path) : [path];
  });
}

function rewriteSpecifier(file, specifier) {
  let target;
  if (specifier.startsWith("@sentinel-proto-gen/")) {
    target = join(
      dist,
      "generated",
      specifier.slice("@sentinel-proto-gen/".length),
    );
  } else if (specifier.startsWith("./") || specifier.startsWith("../")) {
    target = resolve(dirname(file), specifier);
  } else {
    return specifier;
  }

  if (/\.(?:js|mjs|cjs|json)$/.test(specifier)) return specifier;
  if (!existsSync(`${target}.js`)) {
    throw new Error(`${file}: missing emitted import target for ${specifier}`);
  }
  const targetJs = `${target}.js`;
  const path = relative(dirname(file), targetJs).split(sep).join("/");
  return path.startsWith(".") ? path : `./${path}`;
}

for (const file of filesUnder(dist).filter((path) =>
  /(?:\.js|\.d\.ts)$/.test(path),
)) {
  const source = readFileSync(file, "utf8");
  const parsed = ts.createSourceFile(
    file,
    source,
    ts.ScriptTarget.Latest,
    true,
  );
  const edits = [];
  function visit(node) {
    if (
      (ts.isImportDeclaration(node) || ts.isExportDeclaration(node)) &&
      node.moduleSpecifier &&
      ts.isStringLiteral(node.moduleSpecifier)
    ) {
      const literal = node.moduleSpecifier;
      const replacement = rewriteSpecifier(file, literal.text);
      if (replacement !== literal.text) {
        edits.push({
          start: literal.getStart(parsed) + 1,
          end: literal.getEnd() - 1,
          replacement,
        });
      }
    }
    ts.forEachChild(node, visit);
  }
  visit(parsed);
  let output = source;
  for (const edit of edits.reverse()) {
    output =
      output.slice(0, edit.start) + edit.replacement + output.slice(edit.end);
  }
  if (output !== source) writeFileSync(file, output);
}
