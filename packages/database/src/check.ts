// The root db:check script starts the compiled copy after Node loads .env.
// The .js import matches the filename in dist/. TypeScript finds connection.ts
// for this path when it checks and compiles the source.
import { checkDatabase, DatabaseConfigurationError } from "./connection.js";

// The entry point converts the result into a terminal message and exit status.
// Top-level await lets an ES module wait for the check directly in the file.
try {
  // process.env holds the environment inherited by Node and loaded from .env.
  // DATABASE_URL is text if set and undefined if missing. The validator handles both.
  await checkDatabase(process.env.DATABASE_URL);

  // The promise resolves after the query returned 1 and cleanup finished.
  // A successful process normally exits with status 0.
  console.log("Database connection verified (SELECT 1 succeeded).");
} catch (error) {
  // instanceof recognizes a validation error created in connection.ts. The
  // conditional expression chooses its safe setup hint or a fixed message for
  // other failures. Raw driver errors can contain connection details.
  const message = error instanceof DatabaseConfigurationError
    ? error.message
    : "Database connection check failed. Verify the Neon URL, credentials, and network access.";

  // stderr is the output stream for errors. Setting exitCode tells npm and
  // the shell the check failed while allowing Node to finish normally.
  console.error(message);
  process.exitCode = 1;
}
