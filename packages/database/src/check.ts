import { checkDatabase, DatabaseConfigurationError } from "./connection.js";

try {
  await checkDatabase(process.env.DATABASE_URL);
  console.log("Database connection verified (SELECT 1 succeeded).");
} catch (error) {
  const message = error instanceof DatabaseConfigurationError
    ? error.message
    : "Database connection check failed. Verify the Neon URL, credentials, and network access.";
  console.error(message);
  process.exitCode = 1;
}
