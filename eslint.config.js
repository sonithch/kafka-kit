// @ts-check
import js from "@eslint/js";
import prettier from "eslint-config-prettier";
import globals from "globals";
import tseslint from "typescript-eslint";

export default tseslint.config(
  { ignores: ["dist/", "coverage/", "node_modules/"] },
  js.configs.recommended,
  ...tseslint.configs.strictTypeChecked,
  ...tseslint.configs.stylisticTypeChecked,
  {
    languageOptions: {
      globals: globals.node,
      parserOptions: { project: "./tsconfig.eslint.json", tsconfigRootDir: import.meta.dirname },
    },
    rules: {
      "@typescript-eslint/consistent-type-imports": "error",
      "@typescript-eslint/no-floating-promises": "error",
      "@typescript-eslint/restrict-template-expressions": ["error", { allowNumber: true }],
      eqeqeq: ["error", "always"],
      "no-console": "error",
    },
  },
  {
    // Subpath entries (package.json "exports") may import core modules for types only. At runtime they
    // may import only src/shared/* and kafkajs, so the CJS builds never get a second copy of
    // KafkaService/Consumer and the Snappy side effect stays in the main entry.
    files: ["src/presets/**/*.ts", "src/plugins/otel.ts", "src/plugins/prometheus.ts", "src/testing/**/*.ts"],
    rules: {
      "@typescript-eslint/no-restricted-imports": [
        "error",
        {
          patterns: [
            {
              group: ["**/service/*", "**/producer/*", "**/consumer/*", "**/admin/*", "**/client/*"],
              message: "Subpath entries may import core modules with `import type` only; use src/shared/* at runtime.",
              allowTypeImports: true,
            },
          ],
        },
      ],
    },
  },
  {
    files: ["test/**/*.ts"],
    rules: {
      "@typescript-eslint/no-non-null-assertion": "off",
      "@typescript-eslint/no-unsafe-assignment": "off",
      "@typescript-eslint/no-unsafe-member-access": "off",
      "@typescript-eslint/no-unsafe-call": "off",
      "@typescript-eslint/no-unsafe-argument": "off",
      "@typescript-eslint/require-await": "off",
      "@typescript-eslint/no-empty-function": "off",
      // node:test describe/it return promises the runner tracks itself.
      "@typescript-eslint/no-floating-promises": "off",
    },
  },
  { files: ["**/*.js", "**/*.mjs"], ...tseslint.configs.disableTypeChecked },
  // CLI scripts report through the console.
  { files: ["scripts/**/*.mjs"], rules: { "no-console": "off" } },
  prettier
);
