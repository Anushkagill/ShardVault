// describe groups cases, it defines one, and expect checks an outcome.
// beforeEach prepares each case, and vi provides mock functions.
import { beforeEach, describe, expect, it, vi } from "vitest";

// Import the real functions used by check.ts. The .js path matches the emitted
// module name and points to the TypeScript source when Vitest loads the test.
import { checkDatabase, getDatabaseConnectionString } from "../src/connection.js";

// Vitest registers module mocks before evaluating imports that use them.
// vi.hoisted makes this object available to the mock factory at that point.
// Each vi.fn records its calls and lets a test choose what it returns.
const client = vi.hoisted(() => ({
  connect: vi.fn(),
  query: vi.fn(),
  end: vi.fn(),
}));

// The replacement exposes a default export like the real pg import. Its fake
// Client constructor returns the object above. Production logic can then call
// its usual driver methods while the test controls the results.
vi.mock("pg", () => ({
  default: { Client: class { constructor() { return client; } } },
}));

// The reserved .invalid hostname and example password let the tests run
// independently of real credentials, .env, or network access.
const connectionString = "postgresql://developer:example-only@database.example.invalid/development";

describe("database URL", () => {
  // it.each runs one case per input and puts the value in the name at %s.
  // Passing a function to expect lets Vitest observe a synchronous throw.
  // /DATABASE_URL/ is a regular expression that checks for text in the error.
  it.each([undefined, "", " ", "invalid", "https://example.invalid", "postgresql://example.invalid", "postgresql://u:p@example.invalid/"])(
    "rejects missing or incomplete URL %s",
    (value) => expect(() => getDatabaseConnectionString(value)).toThrow(/DATABASE_URL/),
  );

  // A template string inserts the shared fixture into both URLs. Comparing the
  // entire result checks that only the intended connection option changes.
  it("keeps Neon parameters and requires hostname and certificate verification", () => {
    const url = getDatabaseConnectionString(`${connectionString}?sslmode=require&channel_binding=require`);
    expect(url).toBe(`${connectionString}?sslmode=verify-full&channel_binding=require`);
  });

  // With no options in the fixture, this case tests the default TLS policy.
  it("defaults to verified TLS when no mode is supplied", () => {
    expect(getDatabaseConnectionString(connectionString)).toBe(`${connectionString}?sslmode=verify-full`);
  });

  // These URLs are otherwise valid, so each rejection tests the SSL mode rule.
  it.each(["disable", "prefer", "verify-ca"])("rejects sslmode=%s", (mode) => {
    expect(() => getDatabaseConnectionString(`${connectionString}?sslmode=${mode}`)).toThrow(/sslmode/);
  });

  // ^ and $ anchor the expression to the whole message, and escaped periods
  // match literal dots. Checking exact text catches leaks from the input.
  it("keeps the supplied value out of configuration errors", () => {
    expect(() => getDatabaseConnectionString("https://private-value@example.invalid")).toThrow(
      /^DATABASE_URL is incomplete or invalid\. Set DATABASE_URL in the root \.env to the direct PostgreSQL URL from Neon\.$/,
    );
  });
});

describe("database check", () => {
  // Clear previous calls and behavior. By default, connect and end succeed
  // without returning data. query resolves with the minimal row needed for success.
  beforeEach(() => {
    vi.resetAllMocks();
    client.connect.mockResolvedValue(undefined);
    client.query.mockResolvedValue({ rows: [{ reachable: 1 }] });
    client.end.mockResolvedValue(undefined);
  });

  // These matchers verify the call count and arguments, including the exact
  // read-only statement that our code sends to the driver.
  it("runs a read-only query and closes the client", async () => {
    await checkDatabase(connectionString);
    expect(client.connect).toHaveBeenCalledExactlyOnceWith();
    expect(client.query).toHaveBeenCalledExactlyOnceWith("SELECT 1 AS reachable");
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });

  // Mock a rejected connection promise. Awaiting rejects checks the failure
  // before verifying that the query was skipped and cleanup still happened.
  it("closes the client after a failed connection without querying", async () => {
    client.connect.mockRejectedValue(new Error("connection failed"));
    await expect(checkDatabase(connectionString)).rejects.toThrow("connection failed");
    expect(client.query).not.toHaveBeenCalled();
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });

  // Keep the default successful connection and make the query fail. This
  // tests that a later error reaches the caller and still triggers cleanup.
  it("closes the client after a failed query", async () => {
    client.query.mockRejectedValue(new Error("query failed"));
    await expect(checkDatabase(connectionString)).rejects.toThrow("query failed");
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });

  // The driver succeeds here but reports no rows. That exercises the actual
  // verification step, which must distinguish a successful query from proof
  // that the expected result was received.
  it("rejects an unexpected response", async () => {
    client.query.mockResolvedValue({ rows: [] });
    await expect(checkDatabase(connectionString)).rejects.toThrow("unexpected response");
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });
});
