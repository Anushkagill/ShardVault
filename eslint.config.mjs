import javascript from "@eslint/js";
import { defineConfig, globalIgnores } from "eslint/config";
import typescript from "typescript-eslint";

export default defineConfig(
  globalIgnores(["**/dist/", "**/coverage/"]),
  javascript.configs.recommended,
  {
    files: ["**/*.ts"],
    extends: [typescript.configs.recommended],
  },
);
