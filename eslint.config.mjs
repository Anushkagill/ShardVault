// The .mjs extension makes this file an ES module. These imports provide
// the JavaScript preset, helpers for assembling ESLint's configuration, and
// TypeScript-aware rules. npm installs all three through the root manifest.
import javascript from "@eslint/js";
import { defineConfig, globalIgnores } from "eslint/config";
import typescript from "typescript-eslint";

// npm run lint asks ESLint to read this default export. defineConfig combines
// settings that apply everywhere with settings for particular kinds of files.
export default defineConfig(
  // Skip generated build and coverage folders at any level. The source files
  // produce these outputs, so lint findings belong in the editable source.
  globalIgnores(["**/dist/", "**/coverage/"]),
  javascript.configs.recommended,
  {
    // ** can span nested directories, so this covers both the database source
    // and its tests. The preset supplies rules that understand TypeScript
    // syntax. The separate tsc command performs the project's type checking.
    files: ["**/*.ts"],
    extends: [typescript.configs.recommended],
  },
);
