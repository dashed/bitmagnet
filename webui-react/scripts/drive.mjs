// Takes the steps that `spock test` picks from docs/dev/rust-rewrite/spec/webui_question.spock with
// the app's real client. drive-webui-question.sh there starts it.
//
//   node scripts/drive.mjs [BUG]

import { basename } from "node:path";
import { createInterface } from "node:readline";

import { JSDOM } from "jsdom";
import { runnerImport } from "vite";

/** Mistakes in the real source: `[file in src/api, what is there, what is there instead]`. */
const EDITS = {
  "asks-only-after-a-yes": [
    "hooks.ts",
    "      askAgain();\n\n      if (outcome",
    '      if (outcome === "done") askAgain();\n\n      if (outcome',
  ],
  "falls-back-to-graphql": [
    "client.ts",
    "      throw new ApiError(failure);\n",
    "      choice = { ...choice, [name]: choice.version };\n      throw new ApiError(failure);\n",
  ],
  "forgets-the-first-part": ["client.ts", "if (left < Infinity)", "if (left < 0)"],
  "goes-on-forever": ["client.ts", "if (nowLeft >= left)", "if (nowLeft < 0)"],
  "has-no-time-limit": ["client.ts", "}, backend.timeLimitMs);", "}, 2 ** 31 - 1);"],
  "keeps-the-old-request": [
    "hooks.ts",
    "void queryClient.cancelQueries({ queryKey: [question] });",
    "",
  ],
  "last-answer-wins": ["client.ts", "      stop.signal.throwIfAborted();\n", ""],
  "sends-a-lost-change-the-other-way": [
    "client.ts",
    '            return "unknown";\n',
    `            await send("/api/queue/purge", { body: "{}", method: "POST" }).catch(() => null);

            return "unknown";
`,
  ],
  "takes-silence-for-a-no": ["client.ts", "!IS_A_NO[error.reason]", "error.reason === null"],
  "never-cancels": [
    "questions.ts",
    "client.ask(question, request, signal)",
    "client.ask(question, request)",
  ],
};

const [bug] = process.argv.slice(2);
const edit = EDITS[bug];
let isEdited = !edit;

// spock reads stdout.
console.log = console.info = console.error;
process.env.NODE_ENV = "development";

const { window } = new JSDOM("<!doctype html><div id='root'></div>", { url: "http://localhost/" });

for (const [name, value] of Object.entries({
  IS_REACT_ACT_ENVIRONMENT: true,
  document: window.document,
  navigator: window.navigator,
  window,
})) {
  Object.defineProperty(globalThis, name, { configurable: true, value, writable: true });
}

const { module } = await runnerImport("/src/test/drive.tsx", {
  configFile: false,
  logLevel: "error",
  plugins: [
    {
      name: "plant",
      transform(code, id) {
        if (!edit || basename(id) !== edit[0] || !id.includes("/src/api/")) {
          return null;
        }

        const [, there, instead] = edit;

        if (code.split(there).length !== 2) {
          throw new Error(`${edit[0]} doesn't have this once: ${there}`);
        }

        isEdited = true;

        return code.replace(there, instead);
      },
      enforce: "pre",
    },
  ],
  root: new URL("..", import.meta.url).pathname,
});

if (!isEdited) {
  throw new Error(`${edit[0]} was not loaded, so nothing is broken.`);
}

const start = (list) => module.start(window.document.getElementById("root"), bug, list);
let run;

for await (const line of createInterface({ input: process.stdin })) {
  const { action, args, op } = JSON.parse(line);

  if (op === "quit") {
    break;
  }

  let reply;

  if (op === "reset") {
    await run?.close();
    run = await start();
    reply = { state: run.state() };
  } else {
    const name = action.split("::").pop();
    let isTaken;

    if (name === "load") {
      isTaken = run.canLoad();

      if (isTaken) {
        await run.close();
        run = await start(args[0]);
      }
    } else {
      isTaken = await run.step(name, args);
    }

    reply = { outcome: isTaken ? "took" : "refused", state: run.state() };
  }

  process.stdout.write(`${JSON.stringify(reply)}\n`);
}

process.exit(0);
