import js from "@eslint/js";
import reactHooks from "eslint-plugin-react-hooks";
import globals from "globals";
import tseslint from "typescript-eslint";

const ASK_THROUGH_THE_CLIENT = "Ask the server through src/api.";
/** The files of the client itself, and Go's GraphQL. */
const BEHIND_THE_CLIENT = "(^|/)(api|graphql)/.";

export default tseslint.config(
  {
    ignores: ["dist/**/*", "coverage/**/*"],
  },
  js.configs.recommended,
  // Typed-linting rules only apply to tsconfig-covered sources; without this
  // scoping, eslint.config.js itself gets typed rules and eslint crashes.
  ...tseslint.configs.recommendedTypeChecked.map((cfg) => ({
    ...cfg,
    files: ["src/**/*.{ts,tsx}"],
  })),
  {
    files: ["src/**/*.{ts,tsx}"],
    languageOptions: {
      ecmaVersion: "latest",
      globals: {
        ...globals.browser,
        ...globals.es2022,
      },
      parserOptions: {
        project: ["./tsconfig.app.json", "./tsconfig.node.json"],
        tsconfigRootDir: import.meta.dirname,
      },
      sourceType: "module",
    },
    plugins: {
      "react-hooks": reactHooks,
    },
    rules: {
      ...reactHooks.configs.recommended.rules,
      "@typescript-eslint/consistent-type-imports": [
        "error",
        {
          fixStyle: "inline-type-imports",
        },
      ],
      "@typescript-eslint/no-floating-promises": "error",
      "@typescript-eslint/no-misused-promises": [
        "error",
        {
          checksVoidReturn: {
            attributes: false,
          },
        },
      ],
      "no-console": [
        "error",
        {
          allow: ["error", "warn"],
        },
      ],
    },
  },
  // The app gets everything from a server through `src/api`. So a page can't forget a time limit, the
  // end of a request or an error, and doesn't know how a server is asked.
  {
    files: ["src/**/*.{ts,tsx}"],
    ignores: ["src/api/**", "src/test/**"],
    rules: {
      "no-restricted-imports": [
        "error",
        {
          paths: ["@tanstack/react-query", "graphql", "graphql-request"].map((name) => ({
            message: ASK_THROUGH_THE_CLIENT,
            name,
          })),
          patterns: [{ message: ASK_THROUGH_THE_CLIENT, regex: BEHIND_THE_CLIENT }],
        },
      ],
      "no-restricted-syntax": [
        "error",
        {
          message: ASK_THROUGH_THE_CLIENT,
          selector: `ImportExpression[source.value=/${BEHIND_THE_CLIENT.replaceAll("/", "\\u002F")}|react-query/]`,
        },
      ],
    },
  },
  {
    files: ["src/**/*.{ts,tsx}"],
    ignores: ["src/api/client.ts"],
    rules: {
      "no-restricted-globals": [
        "error",
        ...["EventSource", "WebSocket", "XMLHttpRequest", "fetch"].map((name) => ({
          message: ASK_THROUGH_THE_CLIENT,
          name,
        })),
      ],
      "no-restricted-properties": [
        "error",
        ...["globalThis", "self", "window"].flatMap((object) =>
          ["EventSource", "WebSocket", "XMLHttpRequest", "fetch"].map((property) => ({
            message: ASK_THROUGH_THE_CLIENT,
            object,
            property,
          })),
        ),
        { message: ASK_THROUGH_THE_CLIENT, object: "navigator", property: "sendBeacon" },
      ],
    },
  },
  {
    files: ["src/**/*.test.{ts,tsx}", "src/test/**/*.ts"],
    languageOptions: {
      globals: {
        ...globals.browser,
        ...globals.es2022,
        ...globals.vitest,
      },
    },
  },
  {
    files: ["*.cjs", "scripts/**/*.mjs"],
    languageOptions: {
      ecmaVersion: "latest",
      globals: {
        ...globals.es2022,
        ...globals.node,
      },
    },
  },
);
