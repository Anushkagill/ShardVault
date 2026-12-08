import { beforeEach, describe, expect, it, vi } from "vitest";
import { checkDatabase, getDatabaseConnectionString } from "../src/connection.js";

const client = vi.hoisted(() => ({
  connect: vi.fn(),
  query: vi.fn(),
  end: vi.fn(),
}));

vi.mock("pg", () => ({
  default: { Client: class { constructor() { return client; } } },
}));

const connectionString = "postgresql://developer:example-only@database.example.invalid/development";

describe("database URL", () => {
  it.each([undefined, "", " ", "invalid", "https://example.invalid", "postgresql://example.invalid", "postgresql://u:p@example.invalid/"])(
    "rejects missing or incomplete URL %s",
    (value) => expect(() => getDatabaseConnectionString(value)).toThrow(/DATABASE_URL/),
  );

  it("keeps Neon parameters and requires hostname and certificate verification", () => {
    const url = getDatabaseConnectionString(`${connectionString}?sslmode=require&channel_binding=require`);
    expect(url).toBe(`${connectionString}?sslmode=verify-full&channel_binding=require`);
  });

  it("defaults to verified TLS when no mode is supplied", () => {
    expect(getDatabaseConnectionString(connectionString)).toBe(`${connectionString}?sslmode=verify-full`);
  });

  it.each(["disable", "prefer", "verify-ca"])("rejects sslmode=%s", (mode) => {
    expect(() => getDatabaseConnectionString(`${connectionString}?sslmode=${mode}`)).toThrow(/sslmode/);
  });

  it("keeps the supplied value out of configuration errors", () => {
    expect(() => getDatabaseConnectionString("https://private-value@example.invalid")).toThrow(
      /^DATABASE_URL is incomplete or invalid\. Set DATABASE_URL in the root \.env to the direct PostgreSQL URL from Neon\.$/,
    );
  });
});

describe("database check", () => {
  beforeEach(() => {
    vi.resetAllMocks();
    client.connect.mockResolvedValue(undefined);
    client.query.mockResolvedValue({ rows: [{ reachable: 1 }] });
    client.end.mockResolvedValue(undefined);
  });

  it("runs a read-only query and closes the client", async () => {
    await checkDatabase(connectionString);
    expect(client.connect).toHaveBeenCalledExactlyOnceWith();
    expect(client.query).toHaveBeenCalledExactlyOnceWith("SELECT 1 AS reachable");
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });

  it("closes the client after a failed connection without querying", async () => {
    client.connect.mockRejectedValue(new Error("connection failed"));
    await expect(checkDatabase(connectionString)).rejects.toThrow("connection failed");
    expect(client.query).not.toHaveBeenCalled();
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });

  it("closes the client after a failed query", async () => {
    client.query.mockRejectedValue(new Error("query failed"));
    await expect(checkDatabase(connectionString)).rejects.toThrow("query failed");
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });

  it("rejects an unexpected response", async () => {
    client.query.mockResolvedValue({ rows: [] });
    await expect(checkDatabase(connectionString)).rejects.toThrow("unexpected response");
    expect(client.end).toHaveBeenCalledExactlyOnceWith();
  });
});
